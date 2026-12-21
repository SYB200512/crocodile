package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/labulaka521/crocodile/core/metrics"
)

// ---------------------------------------------------------------------------
// 第五阶段第五批（P5）：Retry/Compensate 节点展开、Root 聚合、Queue 晋升、
// dispatch_uncertain 标记与主库恢复扫描辅助。
// ---------------------------------------------------------------------------

func listNodesByRootTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) ([]*NodeExecution, error) {
	query := selectNodeSQL + " WHERE root_execution_id = ? ORDER BY node_execution_id ASC"
	if forUpdate {
		query += " FOR UPDATE"
	}
	rows, err := tx.QueryContext(ctx, query, rootExecutionID)
	if err != nil {
		return nil, storeUnavailable("list root nodes tx", err)
	}
	defer rows.Close()
	nodes := make([]*NodeExecution, 0)
	for rows.Next() {
		node, err := scanNodeRows(rows)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, node)
	}
	if err := rows.Err(); err != nil {
		return nil, storeUnavailable("iterate root nodes tx", err)
	}
	return nodes, nil
}

func findSnapshotNode(cfg *SnapshotConfig, nodePath string) (SnapshotNodeConfig, bool) {
	if cfg == nil {
		return SnapshotNodeConfig{}, false
	}
	for _, n := range cfg.Nodes {
		if n.NodePath == nodePath {
			return n, true
		}
	}
	return SnapshotNodeConfig{}, false
}

func newRetryNode(rootID, snapshotID string, shardID int, now int64, nc SnapshotNodeConfig, retrySeq int, retryOfNodeID string) *NodeExecution {
	return &NodeExecution{
		NodeExecutionID:        ComputeNodeExecutionID(rootID, nc.NodePath, nc.TaskID, retrySeq),
		RootExecutionID:        rootID,
		NodePath:               nc.NodePath,
		NodeRetrySeq:           retrySeq,
		SnapshotID:             snapshotID,
		TaskID:                 nc.TaskID,
		Role:                   nc.Role,
		ShardID:                shardID,
		Status:                 NodePending,
		RetryOfNodeExecutionID: retryOfNodeID,
		CreatedAt:              now,
		UpdatedAt:              now,
	}
}

// expandRetryRootNodes expands a whole-tree retry Root. Every snapshot node must
// correspond one-to-one to an original node of the source Root; node_retry_seq
// inherits the original node's sequence (design 8.1/8.6).
func expandRetryRootNodes(rootID, snapshotID string, shardID int, now int64, cfg *SnapshotConfig, source map[string]*NodeExecution) ([]*NodeExecution, error) {
	if err := ValidateSnapshotConfig(cfg); err != nil {
		return nil, err
	}
	if len(source) != len(cfg.Nodes) {
		return nil, fmt.Errorf("%w: retry source node count %d does not match snapshot nodes %d",
			ErrSnapshotIncomplete, len(source), len(cfg.Nodes))
	}
	nodes := make([]*NodeExecution, 0, len(cfg.Nodes))
	for _, nc := range cfg.Nodes {
		src, ok := source[nc.NodePath]
		if !ok || src == nil {
			return nil, fmt.Errorf("%w: retry source node path %s missing", ErrSnapshotIncomplete, nc.NodePath)
		}
		if src.TaskID != nc.TaskID || src.Role != nc.Role {
			return nil, fmt.Errorf("%w: retry source node %s does not match snapshot node", ErrSnapshotIncomplete, nc.NodePath)
		}
		nodes = append(nodes, newRetryNode(rootID, snapshotID, shardID, now, nc, src.NodeRetrySeq, ""))
	}
	return nodes, nil
}

// AggregateRoot recomputes a Root's status from its persisted Node rows inside
// one MySQL primary transaction (lock order Root -> Node ascending, no fence
// lock). Terminal Roots are immutable and returned unchanged. The update uses a
// conditional CAS and is idempotent.
//
// The returned bool reports whether the Root row was updated.
func AggregateRoot(ctx context.Context, rootExecutionID string) (*RootExecution, bool, error) {
	if rootExecutionID == "" {
		return nil, false, ErrInvalidRequestParam
	}
	roots := NewMySQLRootExecutionRepo()
	var (
		result  *RootExecution
		updated bool
	)
	err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UnixMilli()
		root, err := roots.GetTx(ctx, tx, rootExecutionID, true)
		if err != nil {
			return err
		}
		result = root
		switch root.Status {
		case RootSucceeded, RootFailed, RootCanceled, RootSkipped:
			// 终态不可被后续事件覆盖。
			return nil
		case RootQueued:
			// 排队中无节点，等待晋升事务。
			return nil
		}
		nodes, err := lockRootNodesAscTx(ctx, tx, rootExecutionID)
		if err != nil {
			return err
		}
		// 节点数必须等于 expected_node_count；不一致时不得聚合成错误终态。
		if len(nodes) != root.ExpectedNodeCount {
			reason := fmt.Sprintf("node_count_mismatch: expected=%d actual=%d", root.ExpectedNodeCount, len(nodes))
			if root.Status == RootPending {
				// Pending 完整性校验失败按设计 11.5 置 Failed。
				return updateRootAggregateTx(ctx, tx, root, RootFailed, 0, root.ResultSummary, reason, now, &updated)
			}
			if root.Status != RootUnknown {
				return updateRootAggregateTx(ctx, tx, root, RootUnknown, root.ResultCode, root.ResultSummary, reason, now, &updated)
			}
			return nil
		}

		// Root 已请求取消时，Dispatched/Pending 节点尚未被 Worker 接受（Root 行锁
		// 与 Worker 接受事务串行），在聚合事务内确认取消，不伪造 Running/Unknown 结果。
		if root.CancelRequested {
			reason := root.CancelReason
			for i := range nodes {
				n := &nodes[i]
				if n.Status != NodePending && n.Status != NodeDispatched {
					continue
				}
				res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
					SET status = ?, cancel_requested = 1, cancel_requested_at = ?, cancel_reason = ?,
					    finished_at = ?, updated_at = ?
					WHERE node_execution_id = ? AND root_execution_id = ? AND status IN (?, ?)`,
					string(NodeCanceled), now, reason, now, now,
					n.NodeExecutionID, rootExecutionID, string(NodePending), string(NodeDispatched))
				if err != nil {
					return storeUnavailable("aggregate cancel node", err)
				}
				affected, err := res.RowsAffected()
				if err != nil {
					return storeUnavailable("aggregate cancel node rows", err)
				}
				if affected != 1 {
					return fmt.Errorf("%w: aggregate cancel node %s expected 1 row, got %d",
						ErrDispatchCASConflict, n.NodeExecutionID, affected)
				}
				n.Status = NodeCanceled
				n.CancelRequested = true
				n.CancelReason = reason
				n.FinishedAt = now
			}
		}

		var (
			pendingCount   int
			dispatched     int
			running        int
			unknown        int
			succeeded      int
			failed         int
			canceled       int
			firstFailed    *NodeExecution
			firstUnknown   *NodeExecution
			firstCanceled  *NodeExecution
		)
		for i := range nodes {
			switch nodes[i].Status {
			case NodePending:
				pendingCount++
			case NodeDispatched:
				dispatched++
			case NodeRunning:
				running++
			case NodeUnknown:
				unknown++
				if firstUnknown == nil {
					firstUnknown = &nodes[i]
				}
			case NodeSucceeded:
				succeeded++
			case NodeFailed:
				failed++
				if firstFailed == nil {
					firstFailed = &nodes[i]
				}
			case NodeCanceled:
				canceled++
				if firstCanceled == nil {
					firstCanceled = &nodes[i]
				}
			default:
				unknown++
				if firstUnknown == nil {
					firstUnknown = &nodes[i]
				}
			}
		}

		target := root.Status
		resultCode := root.ResultCode
		resultSummary := root.ResultSummary
		lastError := root.LastError

		if pendingCount == 0 && dispatched == 0 && running == 0 && unknown == 0 {
			// 所有节点已终态。
			switch {
			case root.CancelRequested && canceled > 0:
				target = RootCanceled
				lastError = root.CancelReason
			case failed > 0:
				target = RootFailed
				if firstFailed != nil {
					resultCode = firstFailed.ResultCode
					if firstFailed.LastError != "" {
						lastError = firstFailed.LastError
					} else {
						lastError = fmt.Sprintf("node %s failed", firstFailed.NodePath)
					}
				}
			case canceled > 0:
				target = RootCanceled
				if root.CancelReason != "" {
					lastError = root.CancelReason
				}
			case succeeded == len(nodes):
				target = RootSucceeded
				lastError = ""
			default:
				target = RootFailed
				lastError = "execution finished with unknown node state"
			}
		} else if unknown > 0 {
			target = RootUnknown
			if firstUnknown != nil {
				msg := firstUnknown.LastError
				if msg == "" {
					msg = fmt.Sprintf("node %s unknown", firstUnknown.NodePath)
				}
				lastError = msg
			}
		} else if dispatched > 0 || running > 0 {
			target = RootRunning
		} else if pendingCount > 0 {
			// 仍有 Pending 节点且无活动/未知节点。
			target = RootPending
		}

		if target == root.Status {
			return nil
		}
		return updateRootAggregateTx(ctx, tx, root, target, resultCode, resultSummary, lastError, now, &updated)
	})
	if err != nil {
		return nil, false, err
	}
	return result, updated, nil
}

func updateRootAggregateTx(ctx context.Context, tx *sql.Tx, root *RootExecution,
	target RootStatus, resultCode int, resultSummary, lastError string, now int64, updated *bool) error {

	finishedAt := root.FinishedAt
	switch target {
	case RootSucceeded, RootFailed, RootCanceled, RootSkipped:
		if finishedAt == 0 {
			finishedAt = now
		}
	}
	res, err := tx.ExecContext(ctx, `UPDATE crocodile_task_execution
		SET status = ?, result_code = ?, result_summary = ?, last_error = ?,
		    finished_at = ?, updated_at = ?
		WHERE root_execution_id = ? AND status = ?`,
		string(target), resultCode, nullableString(resultSummary), nullableString(lastError),
		finishedAt, now, root.RootExecutionID, string(root.Status))
	if err != nil {
		return storeUnavailable("aggregate root update", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return storeUnavailable("aggregate root update rows", err)
	}
	if affected != 1 {
		return fmt.Errorf("%w: aggregate root %s %s->%s expected 1 row, got %d",
			ErrDispatchCASConflict, root.RootExecutionID, root.Status, target, affected)
	}
	root.Status = target
	root.ResultCode = resultCode
	root.ResultSummary = resultSummary
	root.LastError = lastError
	root.FinishedAt = finishedAt
	root.UpdatedAt = now
	*updated = true
	if target == RootSucceeded || target == RootFailed || target == RootCanceled || target == RootSkipped {
		start := root.CreatedAt
		if root.StartedAt > 0 {
			start = root.StartedAt
		}
		if start > 0 && finishedAt >= start {
			metrics.RootDuration.WithLabelValues(string(root.Trigger), string(target)).
				Observe(float64(finishedAt-start) / 1000.0)
		}
	}
	return nil
}

// MarkDispatchUncertain records that a dispatched RunTask RPC ended in an
// indeterminate transport outcome (timeout/disconnect/lost response). The node
// stays Dispatched with dispatch_uncertain=1; it is never turned into Unknown or
// Failed by transport errors (design 8.3). Lock order is shard_fence -> Root ->
// Node. Returns true only when the exact node/token/attempt row was marked.
func MarkDispatchUncertain(ctx context.Context, nodeExecutionID, rootExecutionID string, token uint64, attempt int, lastErr string) (bool, error) {
	if nodeExecutionID == "" || rootExecutionID == "" || token == 0 || attempt <= 0 {
		return false, ErrInvalidRequestParam
	}
	repo := NewMySQLNodeExecutionRepo()
	marked := false
	err := runWithDeadlockRetry(ctx, func() error {
		marked = false
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			pre, err := repo.GetTx(ctx, tx, nodeExecutionID, false)
			if err != nil {
				return err
			}
			if pre.RootExecutionID != rootExecutionID {
				return fmt.Errorf("%w: node does not belong to root", ErrDispatchCASConflict)
			}
			if err := lockAndCheckFence(ctx, tx, pre.ShardID, token); err != nil {
				return err
			}
			root, err := NewMySQLRootExecutionRepo().GetTx(ctx, tx, rootExecutionID, true)
			if err != nil {
				return err
			}
			node, err := repo.GetTx(ctx, tx, nodeExecutionID, true)
			if err != nil {
				return err
			}
			if node.RootExecutionID != root.RootExecutionID || node.ShardID != root.ShardID || node.ShardID != pre.ShardID {
				return ErrShardOwnershipMismatch
			}
			if node.Status != NodeDispatched || node.ExecutionToken != token || node.DispatchAttempt != attempt {
				// 旧 attempt/旧 token/已被接受或已终态：不得覆盖。
				return nil
			}
			now := time.Now().UnixMilli()
			res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
				SET dispatch_uncertain = 1, last_error = ?, updated_at = ?
				WHERE node_execution_id = ? AND root_execution_id = ? AND status = ?
				  AND execution_token = ? AND dispatch_attempt = ?`,
				nullableString(lastErr), now, nodeExecutionID, rootExecutionID,
				string(NodeDispatched), token, attempt)
			if err != nil {
				return storeUnavailable("mark dispatch uncertain", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return storeUnavailable("mark dispatch uncertain rows", err)
			}
			if affected == 1 {
				marked = true
				return nil
			}
			// 值未变化时 MySQL 可能返回 0 行；回读确认仍满足精确条件才算成功。
			again, err := repo.GetTx(ctx, tx, nodeExecutionID, true)
			if err != nil {
				return err
			}
			if again.Status == NodeDispatched && again.ExecutionToken == token &&
				again.DispatchAttempt == attempt && again.DispatchUncertain {
				marked = true
			}
			return nil
		})
	})
	if err != nil {
		return false, err
	}
	return marked, nil
}

// PromoteQueuedRoot promotes a single Queued Root to Pending by expanding its
// fixed node set inside one master transaction (design 11.2 / 14.6). It never
// promotes while an active Root exists or when the Root is not the queue head.
// A structural validation failure marks the Root Failed (expected=0, no nodes).
func PromoteQueuedRoot(ctx context.Context, rootExecutionID string) (bool, error) {
	if rootExecutionID == "" {
		return false, ErrInvalidRequestParam
	}
	promoted := false
	err := runWithDeadlockRetry(ctx, func() error {
		promoted = false
		txErr := WithMasterTx(ctx, func(tx *sql.Tx) error {
			now := time.Now().UnixMilli()
			pre, err := GetRootByIDTx(ctx, tx, rootExecutionID, false)
			if err != nil {
				return err
			}
			if pre.Status != RootQueued {
				return nil
			}
			if err := lockTaskRowTx(ctx, tx, pre.TaskID, now); err != nil {
				return err
			}
			root, err := GetRootByIDTx(ctx, tx, rootExecutionID, true)
			if err != nil {
				return err
			}
			if root.Status != RootQueued {
				return nil
			}
			if root.CancelRequested {
				if err := cancelRootCAS(ctx, tx, root.RootExecutionID, RootQueued, now); err != nil {
					return err
				}
				return nil
			}
			// 有活动 Root（Pending/Running/Unknown）时不晋升。
			var activeID string
			err = tx.QueryRowContext(ctx, `SELECT root_execution_id FROM crocodile_task_execution
				WHERE task_id = ? AND status IN (?, ?, ?)
				ORDER BY created_at ASC LIMIT 1 FOR UPDATE`,
				root.TaskID, string(RootPending), string(RootRunning), string(RootUnknown)).Scan(&activeID)
			if err == nil {
				return nil
			}
			if err != sql.ErrNoRows {
				return storeUnavailable("query active roots", err)
			}
			// 必须是队首。
			var headID string
			err = tx.QueryRowContext(ctx, `SELECT root_execution_id FROM crocodile_task_execution
				WHERE task_id = ? AND status = ? AND cancel_requested = 0
				ORDER BY queue_seq ASC, created_at ASC LIMIT 1 FOR UPDATE`,
				root.TaskID, string(RootQueued)).Scan(&headID)
			if err == sql.ErrNoRows || (err == nil && headID != root.RootExecutionID) {
				return nil
			}
			if err != nil {
				return storeUnavailable("query queued head", err)
			}

			snap, err := NewMySQLExecutionSnapshotRepo().GetByRootIDTx(ctx, tx, root.RootExecutionID, false)
			if err != nil {
				return promoteStructuralFailure(ctx, tx, root, fmt.Sprintf("snapshot unavailable: %v", err), now, &promoted)
			}
			cfg, err := snap.DecodeSnapshotConfig()
			if err != nil {
				return promoteStructuralFailure(ctx, tx, root, fmt.Sprintf("snapshot invalid: %v", err), now, &promoted)
			}
			var nodes []*NodeExecution
			switch root.RetryKind {
			case RetryKindNone:
				nodes, err = ExpandRootNodes(root.RootExecutionID, root.SnapshotID, root.ShardID, now, cfg)
				if err != nil {
					return promoteStructuralFailure(ctx, tx, root, err.Error(), now, &promoted)
				}
			case RetryKindRoot:
				srcRoot, srcErr := GetRootByIDTx(ctx, tx, root.RetryOfRootID, false)
				if srcErr != nil {
					return promoteStructuralFailure(ctx, tx, root, fmt.Sprintf("retry source root unavailable: %v", srcErr), now, &promoted)
				}
				if srcRoot.TaskID != root.TaskID {
					return promoteStructuralFailure(ctx, tx, root, "retry source root task mismatch", now, &promoted)
				}
				sourceNodes, listErr := listNodesByRootTx(ctx, tx, srcRoot.RootExecutionID, false)
				if listErr != nil {
					if errors.Is(listErr, ErrExecutionStoreUnavailable) {
						return listErr
					}
					return promoteStructuralFailure(ctx, tx, root, listErr.Error(), now, &promoted)
				}
				byPath := make(map[string]*NodeExecution, len(sourceNodes))
				for i := range sourceNodes {
					byPath[sourceNodes[i].NodePath] = sourceNodes[i]
				}
				nodes, err = expandRetryRootNodes(root.RootExecutionID, root.SnapshotID, root.ShardID, now, cfg, byPath)
				if err != nil {
					return promoteStructuralFailure(ctx, tx, root, err.Error(), now, &promoted)
				}
			case RetryKindNode:
				orig, origErr := NewMySQLNodeExecutionRepo().GetTx(ctx, tx, root.RetryOfNodeExecutionID, false)
				if origErr != nil {
					return promoteStructuralFailure(ctx, tx, root, fmt.Sprintf("retry source node unavailable: %v", origErr), now, &promoted)
				}
				if orig.RootExecutionID != root.RetryOfRootID || orig.TaskID != root.TaskID {
					return promoteStructuralFailure(ctx, tx, root, "retry source node does not belong to source root", now, &promoted)
				}
				nc, ok := findSnapshotNode(cfg, orig.NodePath)
				if !ok || nc.TaskID != orig.TaskID || nc.Role != orig.Role {
					return promoteStructuralFailure(ctx, tx, root, "retry source node missing from snapshot", now, &promoted)
				}
				nodes = []*NodeExecution{newRetryNode(root.RootExecutionID, root.SnapshotID, root.ShardID, now, nc, orig.NodeRetrySeq+1, orig.NodeExecutionID)}
			default:
				return promoteStructuralFailure(ctx, tx, root, fmt.Sprintf("unsupported retry_kind %q", root.RetryKind), now, &promoted)
			}

			expected := len(nodes)
			res, err := tx.ExecContext(ctx, `UPDATE crocodile_task_execution
				SET status = ?, expected_node_count = ?, updated_at = ?
				WHERE root_execution_id = ? AND status = ? AND cancel_requested = 0`,
				string(RootPending), expected, now, root.RootExecutionID, string(RootQueued))
			if err != nil {
				return storeUnavailable("promote queued root CAS", err)
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return storeUnavailable("promote queued root rows", err)
			}
			if affected != 1 {
				return fmt.Errorf("%w: promote root %s expected 1 row, got %d",
					ErrDispatchCASConflict, root.RootExecutionID, affected)
			}
			for _, node := range nodes {
				if err := NewMySQLNodeExecutionRepo().InsertTx(ctx, tx, node); err != nil {
					return err
				}
			}
			promoted = true
			return nil
		})
		return txErr
	})
	if err != nil {
		if errors.Is(err, errTxCommitOutcomeUnknown) {
			root, readErr := NewMySQLRootExecutionRepo().Get(ctx, rootExecutionID)
			if readErr == nil && root.Status != RootQueued {
				return root.Status == RootPending || root.Status == RootSkipped || root.Status == RootFailed, nil
			}
		}
		return false, err
	}
	return promoted, nil
}

func promoteStructuralFailure(ctx context.Context, tx *sql.Tx, root *RootExecution, reason string, now int64, promoted *bool) error {
	res, err := tx.ExecContext(ctx, `UPDATE crocodile_task_execution
		SET status = ?, expected_node_count = 0, last_error = ?, finished_at = ?, updated_at = ?
		WHERE root_execution_id = ? AND status = ? AND cancel_requested = 0`,
		string(RootFailed), nullableString(reason), now, now, root.RootExecutionID, string(RootQueued))
	if err != nil {
		return storeUnavailable("fail queued root structurally", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return storeUnavailable("fail queued root structural rows", err)
	}
	if affected != 1 {
		return fmt.Errorf("%w: structural fail root %s expected 1 row, got %d",
			ErrDispatchCASConflict, root.RootExecutionID, affected)
	}
	*promoted = false
	return nil
}

// GetRootByIDTx is an alias to the Root repo GetTx used by queue promotion.
func GetRootByIDTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) (*RootExecution, error) {
	return NewMySQLRootExecutionRepo().GetTx(ctx, tx, rootExecutionID, forUpdate)
}

// PromoteNextQueuedRoot finds the queue head for taskID and attempts promotion.
func PromoteNextQueuedRoot(ctx context.Context, taskID string) (*RootExecution, bool, error) {
	if err := ValidateTaskID(taskID); err != nil {
		return nil, false, err
	}
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, false, err
	}
	var rootID string
	scanErr := conn.QueryRowContext(ctx, `SELECT root_execution_id FROM crocodile_task_execution
		WHERE task_id = ? AND status = ? AND cancel_requested = 0
		ORDER BY queue_seq ASC, created_at ASC LIMIT 1`, taskID, string(RootQueued)).Scan(&rootID)
	_ = conn.Close()
	if scanErr == sql.ErrNoRows {
		return nil, false, nil
	}
	if scanErr != nil {
		return nil, false, storeUnavailable("lookup next queued root", scanErr)
	}
	promoted, err := PromoteQueuedRoot(ctx, rootID)
	if err != nil {
		return nil, false, err
	}
	root, err := NewMySQLRootExecutionRepo().Get(ctx, rootID)
	if err != nil {
		return nil, false, err
	}
	return root, promoted, nil
}

// ListRootsNeedingReconcile lists non-terminal Roots for a Shard ordered by
// creation time. Master restart recovery uses it to reconcile/aggregate.
// Deprecated: prefer ListRootsNeedingReconcilePage for bounded-memory scans.
func ListRootsNeedingReconcile(ctx context.Context, shardID int) ([]*RootExecution, error) {
	return ListRootsNeedingReconcilePage(ctx, shardID, "", 0)
}

// ListRootsNeedingReconcilePage 使用稳定主键游标分页读取需要恢复的非终态 Root。
// 游标按 root_execution_id ASC 单调推进：即使扫描期间某些 Root 状态变化或退出
// 结果集，也不会导致游标之后的 Root 被永久跳过。afterRootID 为空表示从头开始，
// limit<=0 表示不分页（兼容旧行为）。
func ListRootsNeedingReconcilePage(ctx context.Context, shardID int, afterRootID string, limit int) ([]*RootExecution, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	query := selectRootSQL + ` WHERE status IN (?, ?, ?, ?)`
	args := []interface{}{string(RootPending), string(RootRunning), string(RootUnknown), string(RootQueued)}
	if shardID >= 0 {
		query += ` AND shard_id = ?`
		args = append(args, shardID)
	}
	if afterRootID != "" {
		query += ` AND root_execution_id > ?`
		args = append(args, afterRootID)
	}
	query += ` ORDER BY root_execution_id ASC`
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, storeUnavailable("list roots needing reconcile", err)
	}
	defer rows.Close()
	roots := make([]*RootExecution, 0)
	for rows.Next() {
		root, err := scanRoot(rows)
		if err != nil {
			return nil, err
		}
		roots = append(roots, root)
	}
	if err := rows.Err(); err != nil {
		return nil, storeUnavailable("iterate roots needing reconcile", err)
	}
	return roots, nil
}

// ExecutionStatusCounts 是一次恢复/监控扫描得到的低基数聚合状态，用于
// Prometheus Gauge 刷新与长时间 Unknown 告警。它不包含任何执行标识。
type ExecutionStatusCounts struct {
	Roots            map[RootStatus]int64
	Nodes            map[NodeStatus]int64
	LongUnknownRoots int64
	LongUnknownNodes int64
	NonTerminalRoots int64
}

// CollectExecutionStatusCounts 以只读聚合查询统计 Root/Node 状态分布。
// longUnknownBeforeMs 为 0 时不统计长时间 Unknown。
func CollectExecutionStatusCounts(ctx context.Context, longUnknownBeforeMs int64) (*ExecutionStatusCounts, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	out := &ExecutionStatusCounts{Roots: map[RootStatus]int64{}, Nodes: map[NodeStatus]int64{}}

	rows, err := conn.QueryContext(ctx, `SELECT status, COUNT(*) FROM crocodile_task_execution GROUP BY status`)
	if err != nil {
		return nil, storeUnavailable("count root status", err)
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			rows.Close()
			return nil, storeUnavailable("scan root status count", err)
		}
		out.Roots[RootStatus(status)] = count
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, storeUnavailable("iterate root status count", err)
	}
	rows.Close()

	rows, err = conn.QueryContext(ctx, `SELECT status, COUNT(*) FROM crocodile_node_execution GROUP BY status`)
	if err != nil {
		return nil, storeUnavailable("count node status", err)
	}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			rows.Close()
			return nil, storeUnavailable("scan node status count", err)
		}
		out.Nodes[NodeStatus(status)] = count
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, storeUnavailable("iterate node status count", err)
	}
	rows.Close()

	out.NonTerminalRoots = out.Roots[RootPending] + out.Roots[RootRunning] + out.Roots[RootUnknown] + out.Roots[RootQueued]
	if longUnknownBeforeMs > 0 {
		if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM crocodile_task_execution
			WHERE status = ? AND updated_at < ?`, string(RootUnknown), longUnknownBeforeMs).
			Scan(&out.LongUnknownRoots); err != nil {
			return nil, storeUnavailable("count long unknown roots", err)
		}
		if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM crocodile_node_execution
			WHERE status = ? AND updated_at < ?`, string(NodeUnknown), longUnknownBeforeMs).
			Scan(&out.LongUnknownNodes); err != nil {
			return nil, storeUnavailable("count long unknown nodes", err)
		}
	}
	return out, nil
}

// CancelUnfinishedForFailure cancels the remaining unfinished nodes of a Root
// after a required node deterministically Failed (design 11.5 兄弟取消). Unlike
// a user cancellation it does NOT set root.cancel_requested, so the Root still
// aggregates to Failed once canceled siblings are confirmed. Pending/Dispatched
// nodes become Canceled; Running/Unknown nodes keep their state and only gain
// cancel_requested=1. It returns the nodes that still need an external Worker
// cancel RPC (Running/Unknown).
func CancelUnfinishedForFailure(ctx context.Context, rootExecutionID, reason string) ([]*NodeExecution, error) {
	if rootExecutionID == "" {
		return nil, ErrInvalidRequestParam
	}
	var needCancel []*NodeExecution
	err := runWithDeadlockRetry(ctx, func() error {
		needCancel = nil
		return WithMasterTx(ctx, func(tx *sql.Tx) error {
			now := time.Now().UnixMilli()
			root, err := NewMySQLRootExecutionRepo().GetTx(ctx, tx, rootExecutionID, true)
			if err != nil {
				return err
			}
			switch root.Status {
			case RootSucceeded, RootFailed, RootCanceled, RootSkipped:
				return nil
			}
			nodes, err := lockRootNodesAscTx(ctx, tx, rootExecutionID)
			if err != nil {
				return err
			}
			for i := range nodes {
				n := &nodes[i]
				switch n.Status {
				case NodePending, NodeDispatched:
					res, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
						SET status = ?, cancel_requested = 1, cancel_requested_at = ?, cancel_reason = ?,
						    finished_at = ?, updated_at = ?
						WHERE node_execution_id = ? AND root_execution_id = ? AND status IN (?, ?)`,
						string(NodeCanceled), now, reason, now, now,
						n.NodeExecutionID, rootExecutionID, string(NodePending), string(NodeDispatched))
					if err != nil {
						return storeUnavailable("failure cancel node", err)
					}
					affected, err := res.RowsAffected()
					if err != nil {
						return storeUnavailable("failure cancel node rows", err)
					}
					if affected != 1 {
						return fmt.Errorf("%w: failure cancel node %s expected 1 row, got %d",
							ErrDispatchCASConflict, n.NodeExecutionID, affected)
					}
				case NodeRunning, NodeUnknown:
					if !n.CancelRequested {
						if _, err := tx.ExecContext(ctx, `UPDATE crocodile_node_execution
							SET cancel_requested = 1, cancel_requested_at = ?, cancel_reason = ?, updated_at = ?
							WHERE node_execution_id = ? AND root_execution_id = ? AND status = ?`,
							now, reason, now, n.NodeExecutionID, rootExecutionID, string(n.Status)); err != nil {
							return storeUnavailable("failure mark cancel node", err)
						}
					}
					n.CancelRequested = true
					n.CancelReason = reason
					copied := *n
					needCancel = append(needCancel, &copied)
				}
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return needCancel, nil
}

// ListNonTerminalRootIDsByShard is a lighter variant returning only Root IDs.
func ListNonTerminalRootIDsByShard(ctx context.Context, shardID int) ([]string, error) {
	roots, err := ListRootsNeedingReconcile(ctx, shardID)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(roots))
	for _, r := range roots {
		ids = append(ids, r.RootExecutionID)
	}
	return ids, nil
}


