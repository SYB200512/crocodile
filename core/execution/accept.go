package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/labulaka521/crocodile/core/metrics"
)

// NodeAcceptRequest is the frozen Worker acceptance input defined by design
// 13.4. All identity fields are mandatory; task_id alone is never sufficient
// to identify an execution.
type NodeAcceptRequest struct {
	RootExecutionID string
	NodeExecutionID string
	NodePath        string
	SnapshotID      string
	TaskID          string
	TaskType        int32
	TaskData        []byte
	ShardID         int
	FencingToken    uint64
	DispatchAttempt int
	WorkerID        string
	WorkerRunID     string
	LeaseTTL        time.Duration
}

// AcceptAction is the stable acceptance result (design 13.4).
type AcceptAction string

const (
	AcceptExecute              AcceptAction = "execute"
	AcceptReturnCached         AcceptAction = "return_cached"
	AcceptAlreadyRunning       AcceptAction = "already_running"
	AcceptUnknown              AcceptAction = "unknown"
	AcceptRejectStale          AcceptAction = "reject_stale"
	AcceptRejectNotActive      AcceptAction = "reject_not_active"
	AcceptRejectInvalidState   AcceptAction = "reject_invalid_state"
	AcceptRejectRootCanceled   AcceptAction = "reject_root_canceled"
	AcceptRejectRootNotActive  AcceptAction = "reject_root_not_active"
	AcceptUnavailable          AcceptAction = "unavailable"
)

// Stable machine-readable reasons carried in AcceptDecision.Reason and mapped
// 1:1 to TaskResp.message for rejected/unavailable outcomes.
const (
	ReasonAccepted                   = "accepted"
	ReasonAlreadyRunning             = "already_running"
	ReasonCachedTerminal             = "cached_terminal"
	ReasonUnknown                    = "unknown"
	ReasonStaleFencingToken          = "stale_fencing_token"
	ReasonTokenNotActive             = "token_not_active"
	ReasonShardFenceNotInitialized   = "shard_fence_not_initialized"
	ReasonRootCanceled               = "root_canceled"
	ReasonRootNotActive              = "root_not_active"
	ReasonRootNotFound               = "root_not_found"
	ReasonNodeNotFound               = "node_not_found"
	ReasonNodeNotDispatched          = "node_not_dispatched"
	ReasonNodeIdentityMismatch       = "node_identity_mismatch"
	ReasonShardMismatch              = "shard_mismatch"
	ReasonWorkerIdentityMismatch     = "worker_identity_mismatch"
	ReasonInvalidRequest             = "invalid_request"
	ReasonCommitUncertain            = "commit_uncertain"
	ReasonExecutionStoreUnavailable  = "execution_ledger_unavailable"
	ReasonFenceSourceUnavailable     = "fence_source_unavailable"
	ReasonDeadlockRetryExhausted     = "deadlock_retry_exhausted"
	ReasonAcceptCASConflict          = "accept_cas_conflict"
	ReasonRequestContextDone         = "request_context_done"
)

// AcceptDecision is the authoritative outcome of a Worker accept transaction.
// For reject_* / cached / already_running / unknown outcomes Action determines
// the handling and Reason is a stable reason token. For unavailable outcomes
// the caller must never execute the task.
type AcceptDecision struct {
	Action  AcceptAction
	Reason  string
	Message string
	Status  NodeStatus
	Node    *NodeExecution
}

// NodeFinishRequest is the Worker's authoritative execution result write-back.
type NodeFinishRequest struct {
	NodeExecutionID string
	RootExecutionID string
	WorkerID        string
	WorkerRunID     string
	ExecutionToken  uint64
	Status          NodeStatus
	ResultCode      int
	ResultSummary   string
	OutputRef       string
	LastError       string
}

// NodeCancelOutcome classifies Worker CancelExecution handling.
type NodeCancelOutcome string

const (
	NodeCancelOutcomeDispatchedCanceled NodeCancelOutcome = "dispatched_canceled"
	NodeCancelOutcomeRunningRequested   NodeCancelOutcome = "running_cancel_requested"
	NodeCancelOutcomeUnknown            NodeCancelOutcome = "unknown"
	NodeCancelOutcomeAlreadyTerminal    NodeCancelOutcome = "already_terminal"
	NodeCancelOutcomeNotDispatched      NodeCancelOutcome = "not_dispatched"
	NodeCancelOutcomeStaleToken         NodeCancelOutcome = "stale_fencing_token"
	NodeCancelOutcomeTokenNotActive     NodeCancelOutcome = "token_not_active"
	NodeCancelOutcomeIdentityMismatch   NodeCancelOutcome = "identity_mismatch"
	NodeCancelOutcomeNotFound           NodeCancelOutcome = "not_found"
)

// NodeCancelRequest is the identity-aware cancel request sent by Master to the
// current/previous Worker (design 10.3 / 13.5).
type NodeCancelRequest struct {
	NodeExecutionID string
	RootExecutionID string
	FencingToken    uint64
	Reason          string
}

// NodeCancelResult is the authoritative result of the cancel transaction.
type NodeCancelResult struct {
	Outcome NodeCancelOutcome
	Reason  string
	Node    *NodeExecution
}

const (
	writeProbeTable = "crocodile_internal_probe"
	writeProbeID    = "worker_primary_write"
)

// CheckWritablePrimary verifies the configured authority connection is a
// writable MySQL primary (design 9.6). Worker startup uses it as a self-check.
//
// Besides SELECT @@read_only == 0 it proves actual write capability by
// executing a conditional UPDATE against a dedicated internal probe row inside
// an explicit READ WRITE REPEATABLE READ transaction on the exact same pinned
// connection, then rolling the transaction back. No business table is touched
// and the probe value never persists. Any failure (read-only replica, proxy
// that accepts SELECT/read_only but rejects writes, missing probe row, wrong
// routing) fails closed.
func CheckWritablePrimary(ctx context.Context) error {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "SET TRANSACTION READ WRITE"); err != nil {
		return storeUnavailable("set write probe transaction read write", err)
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return storeUnavailable("begin write probe transaction", err)
	}
	done := false
	defer func() {
		if !done {
			_ = tx.Rollback()
		}
	}()

	now := time.Now().UnixMilli()
	res, err := tx.ExecContext(ctx,
		"UPDATE `"+writeProbeTable+"` SET probe_value = probe_value + 1, updated_at = ? WHERE probe_id = ?",
		now, writeProbeID)
	if err != nil {
		return storeUnavailable("write probe update", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return storeUnavailable("write probe rows affected", err)
	}
	if affected != 1 {
		return fmt.Errorf("%w: write probe row %q affected=%d", ErrExecutionStoreUnavailable, writeProbeID, affected)
	}
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return storeUnavailable("rollback write probe transaction", err)
	}
	done = true
	return nil
}

// AcceptNode performs the Worker acceptance transaction on the MySQL primary
// with the global fixed lock order shard_fence -> Root -> Node (design 9.3,
// 10.2, 10.4). The task may only be started after this returns
// AcceptExecute with a confirmed COMMIT.
func (r *MySQLNodeExecutionRepo) AcceptNode(ctx context.Context, req NodeAcceptRequest) (AcceptDecision, error) {
	if decision, ok := validateNodeAcceptRequest(req); !ok {
		return decision, nil
	}

	var decision AcceptDecision
	err := runWithDeadlockRetry(ctx, func() error {
		var d AcceptDecision
		txErr := WithMasterTx(ctx, func(tx *sql.Tx) error {
			var err error
			d, err = r.acceptNodeTx(ctx, tx, req)
			return err
		})
		if txErr != nil {
			return txErr
		}
		decision = d
		return nil
	})
	if err != nil {
		if errors.Is(err, errTxCommitOutcomeUnknown) {
			// COMMIT outcome is unknown: never start the executor. Re-read the
			// primary and only confirm acceptance when the exact row proves this
			// worker/run/token committed (design 9.3 / 10.2).
			return r.ResolveAcceptCommit(ctx, req)
		}
		return mapAcceptError(ctx, err), err
	}
	return decision, nil
}

// ResolveAcceptCommit reconciles an unknown COMMIT outcome by reading the Node
// row from the MySQL primary. Only Running + worker_id + worker_run_id +
// execution_token matching this exact request confirms acceptance.
func (r *MySQLNodeExecutionRepo) ResolveAcceptCommit(ctx context.Context, req NodeAcceptRequest) (AcceptDecision, error) {
	node, err := r.Get(ctx, req.NodeExecutionID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return AcceptDecision{
				Action:  AcceptUnavailable,
				Reason:  ReasonCommitUncertain,
				Message: "commit outcome unconfirmed: node not found",
			}, fmt.Errorf("%w: %w", ErrExecutionStoreUnavailable, err)
		}
		return AcceptDecision{
			Action:  AcceptUnavailable,
			Reason:  ReasonCommitUncertain,
			Message: "commit outcome unconfirmed: read failed",
		}, err
	}
	if node.Status == NodeRunning &&
		node.WorkerID == req.WorkerID &&
		node.WorkerRunID == req.WorkerRunID &&
		node.ExecutionToken == req.FencingToken &&
		node.RootExecutionID == req.RootExecutionID &&
		node.ShardID == req.ShardID &&
		node.NodePath == req.NodePath &&
		node.SnapshotID == req.SnapshotID &&
		node.TaskID == req.TaskID {
		copied := *node
		return AcceptDecision{
			Action:  AcceptExecute,
			Reason:  ReasonAccepted,
			Message: "commit confirmed accepted",
			Status:  node.Status,
			Node:    &copied,
		}, nil
	}
	copied := *node
	return AcceptDecision{
		Action:  AcceptUnavailable,
		Reason:  ReasonCommitUncertain,
		Message: "commit outcome unconfirmed: ledger does not prove this worker accepted",
		Status:  node.Status,
		Node:    &copied,
	}, fmt.Errorf("%w: commit outcome unconfirmed", ErrExecutionStoreUnavailable)
}

func validateNodeAcceptRequest(req NodeAcceptRequest) (AcceptDecision, bool) {
	reject := func(msg string) (AcceptDecision, bool) {
		return AcceptDecision{
			Action:  AcceptRejectInvalidState,
			Reason:  ReasonInvalidRequest,
			Message: msg,
		}, false
	}
	switch {
	case req.NodeExecutionID == "":
		return reject("node_execution_id is required")
	case req.RootExecutionID == "":
		return reject("root_execution_id is required")
	case req.NodePath == "":
		return reject("node_path is required")
	case req.SnapshotID == "":
		return reject("snapshot_id is required")
	case req.TaskID == "":
		return reject("task_id is required")
	case req.WorkerID == "":
		return reject("worker_id is required")
	case req.WorkerRunID == "":
		return reject("worker_run_id is required")
	case req.ShardID < 0:
		return reject("shard_id is invalid")
	case req.FencingToken == 0:
		return reject("fencing_token is required")
	case req.LeaseTTL <= 0:
		return reject("lease_ttl is required")
	}
	if err := ValidateTaskID(req.TaskID); err != nil {
		return reject("task_id is invalid")
	}
	return AcceptDecision{}, true
}

func (r *MySQLNodeExecutionRepo) acceptNodeTx(ctx context.Context, tx *sql.Tx, req NodeAcceptRequest) (AcceptDecision, error) {
	now := time.Now().UnixMilli()

	// 1) Lock and validate the authoritative Shard fence row first.
	fence, err := GetShardFenceTx(ctx, tx, req.ShardID, true)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return rejectDecision(AcceptRejectNotActive, ReasonShardFenceNotInitialized, "shard fence row does not exist"), nil
		}
		return AcceptDecision{}, fmt.Errorf("fence: %w", err)
	}
	switch {
	case req.FencingToken < fence.CurrentToken:
		return rejectDecision(AcceptRejectStale, ReasonStaleFencingToken, "request fencing token is stale"), nil
	case req.FencingToken > fence.CurrentToken:
		return rejectDecision(AcceptRejectNotActive, ReasonTokenNotActive, "request fencing token is not active"), nil
	}

	// 2) Lock Root and validate cancel gate, active status and whole-tree shard.
	root, err := NewMySQLRootExecutionRepo().GetTx(ctx, tx, req.RootExecutionID, true)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return rejectDecision(AcceptRejectInvalidState, ReasonRootNotFound, "root execution not found"), nil
		}
		return AcceptDecision{}, fmt.Errorf("root: %w", err)
	}
	if root.CancelRequested {
		return rejectDecision(AcceptRejectRootCanceled, ReasonRootCanceled, "root cancel requested"), nil
	}
	if root.Status != RootPending && root.Status != RootRunning {
		return rejectDecision(AcceptRejectRootNotActive, ReasonRootNotActive, "root status does not allow acceptance"), nil
	}
	if root.ShardID != req.ShardID || root.ShardID != ShardOfTask(root.TaskID) {
		return rejectDecision(AcceptRejectInvalidState, ReasonShardMismatch, "root shard does not match request or whole-tree ownership"), nil
	}

	// 3) Lock Node and validate the full execution identity.
	node, err := r.GetTx(ctx, tx, req.NodeExecutionID, true)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return rejectDecision(AcceptRejectInvalidState, ReasonNodeNotFound, "node execution not found"), nil
		}
		return AcceptDecision{}, fmt.Errorf("node: %w", err)
	}
	if node.RootExecutionID != req.RootExecutionID ||
		node.ShardID != req.ShardID ||
		node.NodePath != req.NodePath ||
		node.SnapshotID != req.SnapshotID ||
		node.TaskID != req.TaskID {
		return rejectDecisionStatus(AcceptRejectInvalidState, ReasonNodeIdentityMismatch,
			"node execution identity does not match request", node.Status), nil
	}
	if node.WorkerID != "" && node.WorkerID != req.WorkerID {
		return rejectDecisionStatus(AcceptRejectInvalidState, ReasonWorkerIdentityMismatch,
			"node execution is bound to a different worker", node.Status), nil
	}

	switch node.Status {
	case NodeDispatched:
		if node.ExecutionToken != req.FencingToken {
			return rejectDecisionStatus(AcceptRejectStale, ReasonStaleFencingToken,
				"node dispatch token does not match request token", node.Status), nil
		}
		leaseExpireAt := now + req.LeaseTTL.Milliseconds()
		res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
			SET status = ?, worker_id = ?, worker_run_id = ?, lease_expire_at = ?,
			    started_at = CASE WHEN started_at = 0 THEN ? ELSE started_at END,
			    dispatch_uncertain = 0, updated_at = ?
			WHERE node_execution_id = ? AND status = ? AND execution_token = ?`,
			string(NodeRunning), req.WorkerID, req.WorkerRunID, leaseExpireAt,
			now, now,
			node.NodeExecutionID, string(NodeDispatched), req.FencingToken)
		if err != nil {
			return AcceptDecision{}, storeUnavailable("accept node CAS", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return AcceptDecision{}, storeUnavailable("accept node rows affected", err)
		}
		if affected != 1 {
			return AcceptDecision{}, fmt.Errorf("%w: node accept expected 1 row, got %d", ErrDispatchCASConflict, affected)
		}
		node.Status = NodeRunning
		node.WorkerID = req.WorkerID
		node.WorkerRunID = req.WorkerRunID
		node.LeaseExpireAt = leaseExpireAt
		if node.StartedAt == 0 {
			node.StartedAt = now
		}
		node.DispatchUncertain = false
		node.UpdatedAt = now
		copied := *node
		return AcceptDecision{
			Action:  AcceptExecute,
			Reason:  ReasonAccepted,
			Message: "accepted",
			Status:  NodeRunning,
			Node:    &copied,
		}, nil

	case NodeRunning:
		if node.ExecutionToken != req.FencingToken {
			return rejectDecisionStatus(AcceptRejectStale, ReasonStaleFencingToken,
				"node execution token does not match request token", node.Status), nil
		}
		if node.LeaseExpireAt > now {
			copied := *node
			return AcceptDecision{
				Action:  AcceptAlreadyRunning,
				Reason:  ReasonAlreadyRunning,
				Message: "node execution is already running",
				Status:  NodeRunning,
				Node:    &copied,
			}, nil
		}
		res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
			SET status = ?, last_error = ?, updated_at = ?
			WHERE node_execution_id = ? AND status = ? AND lease_expire_at <= ?`,
			string(NodeUnknown), "worker_lost", now,
			node.NodeExecutionID, string(NodeRunning), now)
		if err != nil {
			return AcceptDecision{}, storeUnavailable("mark running node lost", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return AcceptDecision{}, storeUnavailable("mark running node lost rows affected", err)
		}
		if affected != 1 {
			return AcceptDecision{}, fmt.Errorf("%w: running lease expiry expected 1 row, got %d", ErrDispatchCASConflict, affected)
		}
		node.Status = NodeUnknown
		node.LastError = "worker_lost"
		node.UpdatedAt = now
		copied := *node
		return AcceptDecision{
			Action:  AcceptUnknown,
			Reason:  ReasonUnknown,
			Message: "running lease expired; marked unknown",
			Status:  NodeUnknown,
			Node:    &copied,
		}, nil

	case NodeSucceeded, NodeFailed, NodeCanceled:
		copied := *node
		return AcceptDecision{
			Action:  AcceptReturnCached,
			Reason:  ReasonCachedTerminal,
			Message: "terminal node result is cached; not executed again",
			Status:  node.Status,
			Node:    &copied,
		}, nil

	case NodeUnknown:
		if node.ExecutionToken != req.FencingToken {
			return rejectDecisionStatus(AcceptRejectStale, ReasonStaleFencingToken,
				"node execution token does not match request token", node.Status), nil
		}
		copied := *node
		return AcceptDecision{
			Action:  AcceptUnknown,
			Reason:  ReasonUnknown,
			Message: "node execution status is unknown",
			Status:  NodeUnknown,
			Node:    &copied,
		}, nil

	default: // NodePending or unexpected status
		return rejectDecisionStatus(AcceptRejectInvalidState, ReasonNodeNotDispatched,
			"node execution is not dispatchable by worker acceptance", node.Status), nil
	}
}

func rejectDecision(action AcceptAction, reason, message string) AcceptDecision {
	return AcceptDecision{Action: action, Reason: reason, Message: message}
}

func rejectDecisionStatus(action AcceptAction, reason, message string, status NodeStatus) AcceptDecision {
	return AcceptDecision{Action: action, Reason: reason, Message: message, Status: status}
}

func mapAcceptError(ctx context.Context, err error) AcceptDecision {
	switch {
	case errors.Is(err, ErrStaleFencingToken):
		return rejectDecision(AcceptRejectStale, ReasonStaleFencingToken, "stale fencing token")
	case errors.Is(err, ErrTokenNotActive):
		return rejectDecision(AcceptRejectNotActive, ReasonTokenNotActive, "fencing token is not active")
	case errors.Is(err, ErrExecutionDeadlock):
		return rejectDecision(AcceptUnavailable, ReasonDeadlockRetryExhausted, "database deadlock retry exhausted")
	case errors.Is(err, ErrDispatchCASConflict):
		return rejectDecision(AcceptUnavailable, ReasonAcceptCASConflict, "node acceptance CAS conflict")
	case errors.Is(err, ErrNotWritablePrimary):
		return rejectDecision(AcceptUnavailable, ReasonFenceSourceUnavailable, "database connection is not a writable primary")
	case errors.Is(err, ErrExecutionStoreUnavailable):
		return rejectDecision(AcceptUnavailable, ReasonExecutionStoreUnavailable, "execution store unavailable")
	case ctx.Err() != nil:
		return rejectDecision(AcceptUnavailable, ReasonRequestContextDone, "request context finished")
	default:
		return rejectDecision(AcceptUnavailable, ReasonExecutionStoreUnavailable, "accept transaction failed")
	}
}

// FinishNode writes the Worker execution result into the shared ledger using
// the node's own execution_token + worker_id binding. Terminal rows are never
// overwritten: the same terminal status is idempotent, any conflicting status
// or missing identity binding returns false.
func (r *MySQLNodeExecutionRepo) FinishNode(ctx context.Context, req NodeFinishRequest) (bool, error) {
	if req.NodeExecutionID == "" || req.WorkerID == "" || req.ExecutionToken == 0 {
		return false, ErrInvalidRequestParam
	}
	if req.Status != NodeSucceeded && req.Status != NodeFailed && req.Status != NodeCanceled {
		return false, ErrInvalidRequestParam
	}
	finished := false
	updatedNow := false
	var dispatchedAt int64
	err := runWithDeadlockRetry(ctx, func() error {
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			node, err := r.GetTx(ctx, tx, req.NodeExecutionID, true)
			if err != nil {
				return err
			}
			if req.RootExecutionID != "" && node.RootExecutionID != req.RootExecutionID {
				return ErrShardOwnershipMismatch
			}
			if node.WorkerID != req.WorkerID || node.ExecutionToken != req.ExecutionToken {
				finished = false
				return nil
			}
			if node.Status == req.Status {
				// Idempotent re-write of the same terminal state.
				finished = true
				return nil
			}
			if node.Status != NodeRunning && node.Status != NodeUnknown {
				// Terminal conflict or non-running state: refuse to overwrite.
				finished = false
				return nil
			}
			if req.WorkerRunID != "" && node.WorkerRunID != "" && node.WorkerRunID != req.WorkerRunID &&
				node.Status == NodeRunning {
				// A restarted worker instance must not finish a live lease owned
				// by a different run instance of the same worker.
				finished = false
				return nil
			}
			now := time.Now().UnixMilli()
			res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
				SET status = ?, result_code = ?, result_summary = ?, output_ref = ?,
				    last_error = ?, finished_at = CASE WHEN finished_at = 0 THEN ? ELSE finished_at END,
				    updated_at = ?
				WHERE node_execution_id = ? AND worker_id = ? AND execution_token = ?
				  AND status IN (?, ?)`,
				string(req.Status), req.ResultCode, nullableString(req.ResultSummary),
				req.OutputRef, nullableString(req.LastError), now, now,
				node.NodeExecutionID, req.WorkerID, req.ExecutionToken,
				string(NodeRunning), string(NodeUnknown))
			if err != nil {
				return storeUnavailable("finish node", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return storeUnavailable("finish node rows affected", err)
			}
			if affected != 1 {
				return fmt.Errorf("%w: finish node expected 1 row, got %d", ErrDispatchCASConflict, affected)
			}
			updatedNow = true
			dispatchedAt = node.DispatchedAt
			finished = true
			return nil
		})
	})
	if err != nil {
		metrics.WorkerFinishFailure.WithLabelValues(metrics.ErrorType(err)).Inc()
		if errors.Is(err, errTxCommitOutcomeUnknown) {
			// The result write-back is idempotent; report failure and let the
			// caller retry / let the lease expire into Unknown (never fake ok).
			return false, err
		}
		return false, err
	}
	if updatedNow {
		metrics.WorkerCompleted.WithLabelValues(string(req.Status)).Inc()
		if dispatchedAt > 0 {
			metrics.NodeDuration.WithLabelValues(string(req.Status)).
				Observe(float64(time.Now().UnixMilli()-dispatchedAt) / 1000.0)
		}
	} else if !finished {
		metrics.WorkerFinishFailure.WithLabelValues("rejected").Inc()
	}
	return finished, nil
}

// RenewNodeLease extends the lease while the node is still Running under this
// worker/run/token. A false result means the ledger no longer recognizes this
// execution; the local process is not killed by design 10.3.
func (r *MySQLNodeExecutionRepo) RenewNodeLease(ctx context.Context, nodeExecutionID, workerID, workerRunID string, token uint64, leaseExpireAt int64) (bool, error) {
	if nodeExecutionID == "" || workerID == "" || workerRunID == "" || token == 0 || leaseExpireAt <= 0 {
		return false, ErrInvalidRequestParam
	}
	renewed := false
	err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UnixMilli()
		res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
			SET lease_expire_at = ?, updated_at = ?
			WHERE node_execution_id = ? AND status = ? AND worker_id = ?
			  AND worker_run_id = ? AND execution_token = ?`,
			leaseExpireAt, now, nodeExecutionID, string(NodeRunning),
			workerID, workerRunID, token)
		if err != nil {
			return storeUnavailable("renew node lease", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return storeUnavailable("renew node lease rows affected", err)
		}
		renewed = affected == 1
		return nil
	})
	if err != nil {
		return false, err
	}
	return renewed, nil
}

// MarkExpiredLeases sweeps Running nodes whose lease expired into Unknown with
// last_error='lease_expired' (design 10.3). It is ordered by node_execution_id
// to keep lock acquisition deterministic.
func (r *MySQLNodeExecutionRepo) MarkExpiredLeases(ctx context.Context, nowMs int64) (int64, error) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	var affected int64
	err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
			SET status = ?, last_error = ?, updated_at = ?
			WHERE status = ? AND lease_expire_at < ?
			ORDER BY node_execution_id ASC`,
			string(NodeUnknown), "lease_expired", nowMs,
			string(NodeRunning), nowMs)
		if err != nil {
			return storeUnavailable("mark expired leases", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return storeUnavailable("mark expired leases rows affected", err)
		}
		affected = n
		return nil
	})
	if err != nil {
		return 0, err
	}
	if affected > 0 {
		metrics.WorkerLeaseExpired.Add(float64(affected))
	}
	return affected, nil
}

// MarkWorkerInterrupted implements the Worker restart recovery baseline
// (design 10.3): Running nodes previously accepted by this worker but owned by
// an older run instance are conditionally moved to Unknown with
// last_error='worker_restarted_or_lost'. They are never re-executed.
func (r *MySQLNodeExecutionRepo) MarkWorkerInterrupted(ctx context.Context, workerID, newRunID string) (int64, error) {
	if workerID == "" || newRunID == "" {
		return 0, ErrInvalidRequestParam
	}
	var affected int64
	err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UnixMilli()
		res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
			SET status = ?, last_error = ?, updated_at = ?
			WHERE worker_id = ? AND status = ? AND worker_run_id <> ?
			ORDER BY node_execution_id ASC`,
			string(NodeUnknown), "worker_restarted_or_lost", now,
			workerID, string(NodeRunning), newRunID)
		if err != nil {
			return storeUnavailable("mark worker interrupted", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return storeUnavailable("mark worker interrupted rows affected", err)
		}
		affected = n
		return nil
	})
	if err != nil {
		return 0, err
	}
	if affected > 0 {
		metrics.WorkerRestartRecovery.Add(float64(affected))
	}
	return affected, nil
}

// RequestNodeCancel persists a cancel request for a node without a shard
// token check (internal/Master use). Lock order is Root -> Node. Dispatched
// nodes are CAS-canceled; Running/Unknown nodes only record cancel_requested=1
// and keep their status; terminal and Pending nodes are not overwritten.
func (r *MySQLNodeExecutionRepo) RequestNodeCancel(ctx context.Context, nodeExecutionID, reason string) (bool, error) {
	if nodeExecutionID == "" {
		return false, ErrInvalidRequestParam
	}
	if len(reason) > 255 {
		reason = reason[:255]
	}
	recorded := false
	err := runWithDeadlockRetry(ctx, func() error {
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			pre, err := r.GetTx(ctx, tx, nodeExecutionID, false)
			if err != nil {
				return err
			}
			if _, err := NewMySQLRootExecutionRepo().GetTx(ctx, tx, pre.RootExecutionID, true); err != nil {
				return err
			}
			node, err := r.GetTx(ctx, tx, nodeExecutionID, true)
			if err != nil {
				return err
			}
			ok, err := requestNodeCancelTx(ctx, tx, node, reason, time.Now().UnixMilli())
			if err != nil {
				return err
			}
			recorded = ok
			return nil
		})
	})
	if err != nil {
		return false, err
	}
	return recorded, nil
}

// CancelNodeExecution is the token-aware Worker CancelExecution transaction.
// Lock order is shard_fence -> Root -> Node so it serializes with dispatch and
// acceptance without reversing lock order.
func (r *MySQLNodeExecutionRepo) CancelNodeExecution(ctx context.Context, req NodeCancelRequest) (NodeCancelResult, error) {
	if req.NodeExecutionID == "" || req.RootExecutionID == "" || req.FencingToken == 0 {
		return NodeCancelResult{}, ErrInvalidRequestParam
	}
	reason := req.Reason
	if len(reason) > 255 {
		reason = reason[:255]
	}
	var result NodeCancelResult
	err := runWithDeadlockRetry(ctx, func() error {
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			pre, err := r.GetTx(ctx, tx, req.NodeExecutionID, false)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					result = NodeCancelResult{Outcome: NodeCancelOutcomeNotFound, Reason: ReasonNodeNotFound}
					return nil
				}
				return err
			}
			if pre.RootExecutionID != req.RootExecutionID {
				result = NodeCancelResult{Outcome: NodeCancelOutcomeIdentityMismatch, Reason: ReasonNodeIdentityMismatch, Node: pre}
				return nil
			}
			fence, err := GetShardFenceTx(ctx, tx, pre.ShardID, true)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					result = NodeCancelResult{Outcome: NodeCancelOutcomeTokenNotActive, Reason: ReasonShardFenceNotInitialized, Node: pre}
					return nil
				}
				return fmt.Errorf("fence: %w", err)
			}
			switch {
			case req.FencingToken < fence.CurrentToken:
				result = NodeCancelResult{Outcome: NodeCancelOutcomeStaleToken, Reason: ReasonStaleFencingToken, Node: pre}
				return nil
			case req.FencingToken > fence.CurrentToken:
				result = NodeCancelResult{Outcome: NodeCancelOutcomeTokenNotActive, Reason: ReasonTokenNotActive, Node: pre}
				return nil
			}
			root, err := NewMySQLRootExecutionRepo().GetTx(ctx, tx, pre.RootExecutionID, true)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					result = NodeCancelResult{Outcome: NodeCancelOutcomeNotFound, Reason: ReasonRootNotFound, Node: pre}
					return nil
				}
				return err
			}
			node, err := r.GetTx(ctx, tx, req.NodeExecutionID, true)
			if err != nil {
				return err
			}
			if node.RootExecutionID != root.RootExecutionID || node.RootExecutionID != req.RootExecutionID {
				result = NodeCancelResult{Outcome: NodeCancelOutcomeIdentityMismatch, Reason: ReasonNodeIdentityMismatch, Node: nodePtr(node)}
				return nil
			}

			now := time.Now().UnixMilli()
			switch node.Status {
			case NodeDispatched:
				res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
					SET status = ?, cancel_requested = 1, cancel_requested_at = ?, cancel_reason = ?,
					    finished_at = ?, last_error = ?, updated_at = ?
					WHERE node_execution_id = ? AND status = ?`,
					string(NodeCanceled), now, reason, now, "canceled_before_accept", now,
					node.NodeExecutionID, string(NodeDispatched))
				if err != nil {
					return storeUnavailable("cancel dispatched node", err)
				}
				affected, err := res.RowsAffected()
				if err != nil {
					return storeUnavailable("cancel dispatched node rows affected", err)
				}
				if affected != 1 {
					return fmt.Errorf("%w: cancel dispatched expected 1 row, got %d", ErrDispatchCASConflict, affected)
				}
				node.Status = NodeCanceled
				node.CancelRequested = true
				node.CancelRequestedAt = now
				node.CancelReason = reason
				node.FinishedAt = now
				node.LastError = "canceled_before_accept"
				node.UpdatedAt = now
				result = NodeCancelResult{Outcome: NodeCancelOutcomeDispatchedCanceled, Reason: "canceled_before_accept", Node: nodePtr(node)}
			case NodeRunning, NodeUnknown:
				res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
					SET cancel_requested_at = CASE WHEN cancel_requested_at = 0 THEN ? ELSE cancel_requested_at END,
					    cancel_requested = 1, cancel_reason = ?, updated_at = ?
					WHERE node_execution_id = ? AND status = ?`,
					now, reason, now, node.NodeExecutionID, string(node.Status))
				if err != nil {
					return storeUnavailable("request node cancel", err)
				}
				affected, err := res.RowsAffected()
				if err != nil {
					return storeUnavailable("request node cancel rows affected", err)
				}
				if affected != 1 {
					return fmt.Errorf("%w: request node cancel expected 1 row, got %d", ErrDispatchCASConflict, affected)
				}
				if node.CancelRequestedAt == 0 {
					node.CancelRequestedAt = now
				}
				node.CancelRequested = true
				node.CancelReason = reason
				node.UpdatedAt = now
				if node.Status == NodeUnknown {
					result = NodeCancelResult{Outcome: NodeCancelOutcomeUnknown, Reason: "cancel_requested_unknown", Node: nodePtr(node)}
				} else {
					result = NodeCancelResult{Outcome: NodeCancelOutcomeRunningRequested, Reason: "cancel_requested", Node: nodePtr(node)}
				}
			case NodeSucceeded, NodeFailed, NodeCanceled:
				result = NodeCancelResult{Outcome: NodeCancelOutcomeAlreadyTerminal, Reason: "terminal_not_overwritten", Node: nodePtr(node)}
			default:
				result = NodeCancelResult{Outcome: NodeCancelOutcomeNotDispatched, Reason: "not_dispatched", Node: nodePtr(node)}
			}
			return nil
		})
	})
	if err != nil {
		return NodeCancelResult{}, err
	}
	return result, nil
}

func requestNodeCancelTx(ctx context.Context, tx *sql.Tx, node *NodeExecution, reason string, now int64) (bool, error) {
	switch node.Status {
	case NodeDispatched:
		res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
			SET status = ?, cancel_requested = 1, cancel_requested_at = ?, cancel_reason = ?,
			    finished_at = ?, updated_at = ?
			WHERE node_execution_id = ? AND status = ?`,
			string(NodeCanceled), now, reason, now, now,
			node.NodeExecutionID, string(NodeDispatched))
		if err != nil {
			return false, storeUnavailable("cancel dispatched node", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return false, storeUnavailable("cancel dispatched node rows affected", err)
		}
		if affected != 1 {
			return false, fmt.Errorf("%w: cancel dispatched expected 1 row, got %d", ErrDispatchCASConflict, affected)
		}
		return true, nil
	case NodeRunning, NodeUnknown:
		res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
			SET cancel_requested_at = CASE WHEN cancel_requested_at = 0 THEN ? ELSE cancel_requested_at END,
			    cancel_requested = 1, cancel_reason = ?, updated_at = ?
			WHERE node_execution_id = ? AND status = ?`,
			now, reason, now, node.NodeExecutionID, string(node.Status))
		if err != nil {
			return false, storeUnavailable("request node cancel", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return false, storeUnavailable("request node cancel rows affected", err)
		}
		if affected != 1 {
			return false, fmt.Errorf("%w: request node cancel expected 1 row, got %d", ErrDispatchCASConflict, affected)
		}
		return true, nil
	default:
		return false, nil
	}
}

func nodePtr(node *NodeExecution) *NodeExecution {
	if node == nil {
		return nil
	}
	copied := *node
	return &copied
}
