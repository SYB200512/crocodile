package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/labulaka521/crocodile/core/metrics"
)

// DispatchNode performs the first dispatch of a Pending node inside a single
// MySQL primary transaction. The fixed lock order is shard_fence -> Root -> Node
// (design 9.6). The caller must hold valid Shard Leadership for ownerToken.
func (r *MySQLNodeExecutionRepo) DispatchNode(ctx context.Context, nodeExecutionID string, ownerToken uint64, owner, preferredWorker string) (bool, error) {
	_ = preferredWorker // Not persisted by the frozen node schema in this batch.
	if nodeExecutionID == "" || ownerToken == 0 {
		return false, ErrInvalidRequestParam
	}
	ok := false
	err := runWithDeadlockRetry(ctx, func() error {
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			pre, err := r.GetTx(ctx, tx, nodeExecutionID, false)
			if err != nil {
				return err
			}
			if err := lockAndCheckFence(ctx, tx, pre.ShardID, ownerToken); err != nil {
				return err
			}
			root, err := getRootForDispatchTx(ctx, tx, pre.RootExecutionID, pre.ShardID)
			if err != nil {
				return err
			}
			node, err := r.GetTx(ctx, tx, nodeExecutionID, true)
			if err != nil {
				return err
			}
			if node.RootExecutionID != root.RootExecutionID ||
				node.ShardID != root.ShardID ||
				node.ShardID != pre.ShardID ||
				node.RootExecutionID != pre.RootExecutionID {
				return ErrShardOwnershipMismatch
			}
			if node.Status != NodePending {
				return ErrNodeNotDispatchable
			}
			// Pending nodes have never been dispatched; a non-zero token here is
			// ledger corruption and must fail closed.
			if node.ExecutionToken != 0 {
				return ErrNodeNotDispatchable
			}

			now := time.Now().UnixMilli()
			res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
				SET status = ?, dispatch_attempt = dispatch_attempt + 1,
				    dispatch_uncertain = 0, execution_token = ?, owner = ?,
				    dispatched_at = ?, updated_at = ?
				WHERE node_execution_id = ? AND root_execution_id = ? AND shard_id = ?
				  AND status = ? AND execution_token = 0`,
				string(NodeDispatched), ownerToken, owner, now, now,
				node.NodeExecutionID, root.RootExecutionID, root.ShardID,
				string(NodePending))
			if err != nil {
				return storeUnavailable("dispatch node", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return storeUnavailable("dispatch node rows affected", err)
			}
			if affected != 1 {
				return fmt.Errorf("%w: node dispatch expected 1 row, got %d", ErrDispatchCASConflict, affected)
			}

			if err := transitionRootToRunningTx(ctx, tx, root, now); err != nil {
				return err
			}
			ok = true
			return nil
		})
	})
	if err != nil {
		metrics.DispatchFailure.WithLabelValues("dispatch", metrics.ErrorType(err)).Inc()
		return false, err
	}
	if ok {
		metrics.DispatchSuccess.WithLabelValues("dispatch").Inc()
	}
	return ok, nil
}

// RedispatchNode re-dispatches a Dispatched node whose previous dispatch may be
// uncertain, binding the current active owner token. It never touches Running or
// terminal nodes. Lock order is shard_fence -> Root -> Node.
func (r *MySQLNodeExecutionRepo) RedispatchNode(ctx context.Context, nodeExecutionID string, ownerToken uint64, preferredWorker string) (bool, error) {
	_ = preferredWorker // Not persisted by the frozen node schema in this batch.
	if nodeExecutionID == "" || ownerToken == 0 {
		return false, ErrInvalidRequestParam
	}
	ok := false
	err := runWithDeadlockRetry(ctx, func() error {
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			pre, err := r.GetTx(ctx, tx, nodeExecutionID, false)
			if err != nil {
				return err
			}
			if err := lockAndCheckFence(ctx, tx, pre.ShardID, ownerToken); err != nil {
				return err
			}
			root, err := getRootForDispatchTx(ctx, tx, pre.RootExecutionID, pre.ShardID)
			if err != nil {
				return err
			}
			node, err := r.GetTx(ctx, tx, nodeExecutionID, true)
			if err != nil {
				return err
			}
			if node.RootExecutionID != root.RootExecutionID ||
				node.ShardID != root.ShardID ||
				node.ShardID != pre.ShardID ||
				node.RootExecutionID != pre.RootExecutionID {
				return ErrShardOwnershipMismatch
			}
			if node.Status != NodeDispatched {
				return ErrNodeNotDispatchable
			}
			// Redispatch may upgrade an older owner token to the currently active
			// token, but a node token greater than the active token (or zero)
			// indicates corruption or a stale caller and must fail closed.
			if node.ExecutionToken == 0 || node.ExecutionToken > ownerToken {
				return ErrStaleFencingToken
			}

			now := time.Now().UnixMilli()
			res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
				SET dispatch_attempt = dispatch_attempt + 1, dispatch_uncertain = 0,
				    execution_token = ?, updated_at = ?
				WHERE node_execution_id = ? AND root_execution_id = ? AND shard_id = ?
				  AND status = ? AND execution_token <= ?`,
				ownerToken, now,
				node.NodeExecutionID, root.RootExecutionID, root.ShardID,
				string(NodeDispatched), ownerToken)
			if err != nil {
				return storeUnavailable("redispatch node", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return storeUnavailable("redispatch node rows affected", err)
			}
			if affected != 1 {
				return fmt.Errorf("%w: node redispatch expected 1 row, got %d", ErrDispatchCASConflict, affected)
			}

			if err := transitionRootToRunningTx(ctx, tx, root, now); err != nil {
				return err
			}
			ok = true
			return nil
		})
	})
	if err != nil {
		metrics.DispatchFailure.WithLabelValues("redispatch", metrics.ErrorType(err)).Inc()
		metrics.Redispatch.WithLabelValues("failure").Inc()
		return false, err
	}
	if ok {
		metrics.Redispatch.WithLabelValues("success").Inc()
	}
	return ok, nil
}

// getRootForDispatchTx locks the Root row and validates whole-tree Shard
// ownership, cancel_requested=0 and dispatchable status (Pending/Running).
func getRootForDispatchTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, expectedShardID int) (*RootExecution, error) {
	root, err := NewMySQLRootExecutionRepo().GetTx(ctx, tx, rootExecutionID, true)
	if err != nil {
		return nil, err
	}
	if root.CancelRequested {
		return nil, ErrRootCanceled
	}
	if root.Status != RootPending && root.Status != RootRunning {
		return nil, ErrRootNotActive
	}
	wantShard := ShardOfTask(root.TaskID)
	if root.ShardID != wantShard || root.ShardID != expectedShardID {
		return nil, ErrShardOwnershipMismatch
	}
	return root, nil
}

func transitionRootToRunningTx(ctx context.Context, tx *sql.Tx, root *RootExecution, now int64) error {
	res, err := tx.ExecContext(ctx, `UPDATE crocodile_task_execution
		SET status = ?, started_at = CASE WHEN started_at = 0 THEN ? ELSE started_at END, updated_at = ?
		WHERE root_execution_id = ? AND status = ? AND cancel_requested = 0`,
		string(RootRunning), now, now, root.RootExecutionID, string(RootPending))
	if err != nil {
		return storeUnavailable("transition root running", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return storeUnavailable("transition root rows affected", err)
	}
	if root.Status == RootPending && affected != 1 {
		return fmt.Errorf("%w: root Pending->Running expected 1 row, got %d", ErrDispatchCASConflict, affected)
	}
	if root.Status == RootRunning && affected != 0 {
		return fmt.Errorf("%w: root already Running affected %d rows", ErrDispatchCASConflict, affected)
	}
	return nil
}

func lockAndCheckFence(ctx context.Context, tx *sql.Tx, shardID int, token uint64) error {
	return NewMySQLShardFenceRepo().LockAndCheck(ctx, tx, shardID, token)
}

// runWithDeadlockRetry retries a whole transaction a bounded number of times
// when MySQL reports a deadlock/lock-wait timeout (design 18 #15).
func runWithDeadlockRetry(ctx context.Context, fn func() error) error {
	const maxAttempts = 3
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		lastErr = fn()
		if lastErr == nil || !errors.Is(lastErr, ErrExecutionDeadlock) {
			return lastErr
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return lastErr
}
