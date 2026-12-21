package execution

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// RequestRootCancel persists cancel_requested=1 on the Root and, only for
// Pending/Queued roots whose nodes have not been accepted by a Worker, cancels
// the unaccepted nodes and the Root in the same transaction. The lock order is
// Root -> Node (ordered by node_execution_id) and this transaction never locks
// crocodile_shard_fence (design 11.3 / 9.6).
//
// Running/Unknown roots only record cancel_requested and keep their node facts
// untouched; terminating external Worker processes is not attempted here.
// It returns false when the Root is already in a terminal state and therefore
// cannot accept a cancellation request.
func (r *MySQLRootExecutionRepo) RequestRootCancel(ctx context.Context, rootExecutionID, reason string) (bool, error) {
	if rootExecutionID == "" || len(reason) > 255 {
		return false, ErrInvalidRequestParam
	}
	canceled := false
	err := runWithDeadlockRetry(ctx, func() error {
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			now := time.Now().UnixMilli()
			root, err := r.GetTx(ctx, tx, rootExecutionID, true)
			if err != nil {
				return err
			}
			switch root.Status {
			case RootPending, RootQueued, RootRunning, RootUnknown:
			default:
				canceled = false
				return nil
			}

			res, err := tx.ExecContext(ctx, `UPDATE crocodile_task_execution
				SET cancel_requested = 1, cancel_requested_at = ?, cancel_reason = ?, updated_at = ?
				WHERE root_execution_id = ? AND status IN (?, ?, ?, ?)`,
				now, reason, now, root.RootExecutionID,
				string(RootPending), string(RootQueued), string(RootRunning), string(RootUnknown))
			if err != nil {
				return storeUnavailable("request root cancel", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return storeUnavailable("request root cancel rows affected", err)
			}
			if affected != 1 {
				// A repeated cancellation of an already cancel_requested running
				// root may produce 0 changed rows if all values are unchanged.
				if !root.CancelRequested {
					return fmt.Errorf("%w: root cancel expected 1 row, got %d", ErrDispatchCASConflict, affected)
				}
			}

			if root.Status == RootRunning || root.Status == RootUnknown {
				canceled = true
				return nil
			}

			if root.Status == RootQueued {
				if err := cancelRootCAS(ctx, tx, root.RootExecutionID, RootQueued, now); err != nil {
					return err
				}
				canceled = true
				return nil
			}

			// Root is Pending. Lock its nodes in node_execution_id order.
			nodes, err := lockRootNodesAscTx(ctx, tx, root.RootExecutionID)
			if err != nil {
				return err
			}
			hasAccepted := false
			for _, node := range nodes {
				switch node.Status {
				case NodePending, NodeDispatched:
					// Root is locked, so a Worker acceptance transaction cannot
					// commit between our Root lock and this Node lock: any node
					// still Pending/Dispatched has not been accepted.
					nres, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
						SET status = ?, cancel_requested = 1, cancel_requested_at = ?,
						    cancel_reason = ?, finished_at = ?, updated_at = ?
						WHERE node_execution_id = ? AND status IN (?, ?)`,
						string(NodeCanceled), now, reason, now, now,
						node.NodeExecutionID, string(NodePending), string(NodeDispatched))
					if err != nil {
						return storeUnavailable("cancel pending node", err)
					}
					n, err := nres.RowsAffected()
					if err != nil {
						return storeUnavailable("cancel pending node rows affected", err)
					}
					if n != 1 {
						return fmt.Errorf("%w: node cancel expected 1 row, got %d", ErrDispatchCASConflict, n)
					}
				case NodeRunning, NodeUnknown:
					// Worker acceptance is an execution fact that cancellation
					// must not overwrite; keep the node state intact.
					hasAccepted = true
				default:
					// Terminal nodes keep their existing result facts.
				}
			}
			if !hasAccepted {
				if err := cancelRootCAS(ctx, tx, root.RootExecutionID, RootPending, now); err != nil {
					return err
				}
			}
			canceled = true
			return nil
		})
	})
	if err != nil {
		return false, err
	}
	return canceled, nil
}

func cancelRootCAS(ctx context.Context, tx *sql.Tx, rootExecutionID string, from RootStatus, now int64) error {
	res, err := tx.ExecContext(ctx, `UPDATE crocodile_task_execution
		SET status = ?, finished_at = ?, updated_at = ?
		WHERE root_execution_id = ? AND status = ? AND cancel_requested = 1`,
		string(RootCanceled), now, now, rootExecutionID, string(from))
	if err != nil {
		return storeUnavailable("cancel root CAS", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return storeUnavailable("cancel root CAS rows affected", err)
	}
	if affected != 1 {
		return fmt.Errorf("%w: root %s->Canceled expected 1 row, got %d", ErrDispatchCASConflict, from, affected)
	}
	return nil
}

func lockRootNodesAscTx(ctx context.Context, tx *sql.Tx, rootExecutionID string) ([]NodeExecution, error) {
	rows, err := tx.QueryContext(ctx, selectNodeSQL+
		" WHERE root_execution_id = ? ORDER BY node_execution_id ASC FOR UPDATE", rootExecutionID)
	if err != nil {
		return nil, storeUnavailable("lock root nodes", err)
	}
	defer rows.Close()
	var nodes []NodeExecution
	for rows.Next() {
		node, err := scanNodeRows(rows)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, *node)
	}
	if err := rows.Err(); err != nil {
		return nil, storeUnavailable("iterate root nodes", err)
	}
	return nodes, nil
}
