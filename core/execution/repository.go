package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/metrics"
)

// RootExecutionRepository 持久化 crocodile_task_execution 表的行数据，
// 并借助 uk_root_idempotency 唯一键作为幂等性的原子权威来源。
type RootExecutionRepository interface {
	Insert(ctx context.Context, root *RootExecution) error
	InsertTx(ctx context.Context, tx *sql.Tx, root *RootExecution) error
	Get(ctx context.Context, rootExecutionID string) (*RootExecution, error)
	GetTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) (*RootExecution, error)
	GetByIdempotencyKey(ctx context.Context, key []byte) (*RootExecution, error)
	GetByIdempotencyKeyTx(ctx context.Context, tx *sql.Tx, key []byte, forUpdate bool) (*RootExecution, error)
	RequestRootCancel(ctx context.Context, rootExecutionID, reason string) (bool, error)
}

// NodeExecutionRepository 持久化 crocodile_node_execution 表的行数据，
// 该表同时也是 Worker 共享的执行台账。
type NodeExecutionRepository interface {
	Insert(ctx context.Context, node *NodeExecution) error
	InsertTx(ctx context.Context, tx *sql.Tx, node *NodeExecution) error
	Get(ctx context.Context, nodeExecutionID string) (*NodeExecution, error)
	GetTx(ctx context.Context, tx *sql.Tx, nodeExecutionID string, forUpdate bool) (*NodeExecution, error)
	GetByPath(ctx context.Context, rootExecutionID, nodePath string, nodeRetrySeq int) (*NodeExecution, error)
	ListByRoot(ctx context.Context, rootExecutionID string) ([]NodeExecution, error)
	DispatchNode(ctx context.Context, nodeExecutionID string, ownerToken uint64, owner, preferredWorker string) (bool, error)
	RedispatchNode(ctx context.Context, nodeExecutionID string, ownerToken uint64, preferredWorker string) (bool, error)
	// Worker 共享执行台账（第五阶段第 4 批）。
	AcceptNode(ctx context.Context, req NodeAcceptRequest) (AcceptDecision, error)
	ResolveAcceptCommit(ctx context.Context, req NodeAcceptRequest) (AcceptDecision, error)
	FinishNode(ctx context.Context, req NodeFinishRequest) (bool, error)
	RenewNodeLease(ctx context.Context, nodeExecutionID, workerID, workerRunID string, token uint64, leaseExpireAt int64) (bool, error)
	RequestNodeCancel(ctx context.Context, nodeExecutionID, reason string) (bool, error)
	CancelNodeExecution(ctx context.Context, req NodeCancelRequest) (NodeCancelResult, error)
	MarkExpiredLeases(ctx context.Context, nowMs int64) (int64, error)
	MarkWorkerInterrupted(ctx context.Context, workerID, newRunID string) (int64, error)
}

// ShardFenceRepository 在 MySQL 主库上持久化并加锁 crocodile_shard_fence 表。
// 它绝不使用只读副本或本地缓存作为数据来源。
type ShardFenceRepository interface {
	Activate(ctx context.Context, shardID int, token uint64, ownerNode, ownerInstance string) (bool, error)
	Get(ctx context.Context, shardID int) (*ShardFence, error)
	LockAndCheck(ctx context.Context, tx *sql.Tx, shardID int, token uint64) error
}

// MySQLRootExecutionRepo 是基于 MySQL 主库的实现。
type MySQLRootExecutionRepo struct{}

// NewMySQLRootExecutionRepo 创建 Root 执行仓库。
func NewMySQLRootExecutionRepo() *MySQLRootExecutionRepo { return &MySQLRootExecutionRepo{} }

// MySQLNodeExecutionRepo 是基于 MySQL 主库的实现。
type MySQLNodeExecutionRepo struct{}

// NewMySQLNodeExecutionRepo 创建 Node 执行仓库。
func NewMySQLNodeExecutionRepo() *MySQLNodeExecutionRepo { return &MySQLNodeExecutionRepo{} }

// MySQLShardFenceRepo 是基于 MySQL 主库的实现。
// 实现 ShardFenceRepository 接口， 执行分片 fence 操作。
type MySQLShardFenceRepo struct{}

// NewMySQLShardFenceRepo 创建分片 fence 仓库。
func NewMySQLShardFenceRepo() *MySQLShardFenceRepo { return &MySQLShardFenceRepo{} }

// WithMasterTx 在确认连接不是只读之后，于已配置的 MySQL 连接上以事务方式执行 fn。
// 执行失败会回滚，提交失败则让事务保持未提交状态（fail-closed，失败即拒绝）。
func WithMasterTx(ctx context.Context, fn func(tx *sql.Tx) error) (err error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	// 在上面已校验过的主库连接上，显式把下一个事务标记为 READ WRITE，
	// 这样加锁读和写操作就不会被静默路由到只读会话（设计 9.6）。
	if _, err := conn.ExecContext(ctx, "SET TRANSACTION READ WRITE"); err != nil {
		return storeUnavailable("set transaction read write", err)
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return storeUnavailable("begin transaction", err)
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
		if err != nil && err != sql.ErrTxDone {
			_ = tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		// 显式标记提交失败：即使客户端没有收到响应，服务器也可能已经提交了事务。
		// 依赖持久化标识回读的调用方必须先做对账，再报告失败（设计 7.6 / 测试 38）。
		return fmt.Errorf("%w: %w", storeUnavailable("commit transaction", err), errTxCommitOutcomeUnknown)
	}
	return nil
}

// errTxCommitOutcomeUnknown 标记 COMMIT 返回的错误：此时客户端无法判断
// MySQL 究竟已提交还是回滚了该事务。
var errTxCommitOutcomeUnknown = errors.New("execution: transaction commit outcome unknown")

func acquireMasterConn(ctx context.Context) (*sql.Conn, error) {
	conn, err := db.GetConn(ctx)
	if err != nil {
		return nil, storeUnavailable("get connection", err)
	}
	var readOnly sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT @@read_only").Scan(&readOnly); err != nil {
		_ = conn.Close()
		return nil, storeUnavailable("check read_only", err)
	}
	if !readOnly.Valid || readOnly.Int64 != 0 {
		_ = conn.Close()
		return nil, ErrNotWritablePrimary
	}
	return conn, nil
}

func storeUnavailable(op string, err error) error {
	if err == nil {
		return ErrExecutionStoreUnavailable
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && (mysqlErr.Number == 1213 || mysqlErr.Number == 1205) {
		return fmt.Errorf("%w: %s: %v: %w", ErrExecutionStoreUnavailable, op, err, ErrExecutionDeadlock)
	}
	return fmt.Errorf("%w: %s: %v", ErrExecutionStoreUnavailable, op, err)
}

func isDuplicateKey(err error) (string, bool) {
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1062 {
		return "", false
	}
	return strings.ToLower(mysqlErr.Message), true
}

func classifyRootDuplicate(err error) error {
	msg, dup := isDuplicateKey(err)
	if !dup {
		return nil
	}
	if strings.Contains(msg, "uk_root_idempotency") {
		return ErrIdempotencyKeyConflict
	}
	// 主键重复或该表上任何预期之外的重复都不能被静默合并，必须 fail-closed。
	return ErrRootExecutionIDConflict
}

func classifyNodeDuplicate(err error) error {
	msg, dup := isDuplicateKey(err)
	if !dup {
		return nil
	}
	if strings.Contains(msg, "uk_node_path") {
		return ErrNodePathConflict
	}
	return ErrNodeExecutionIDConflict
}

func validateRootForInsert(root *RootExecution) error {
	if root == nil {
		return ErrInvalidIdentity
	}
	if err := ValidateTaskID(root.TaskID); err != nil {
		return err
	}
	if len(root.IdempotencyKey) == 0 || len(root.IdempotencyKey) > MaxIdempotencyKeyLen {
		return ErrInvalidIdentity
	}
	if root.RootExecutionID == "" ||
		root.RootExecutionID != ComputeRootExecutionIDFromFrame(root.IdempotencyKey) {
		return ErrRootIdentityMismatch
	}
	_, isAPI, err := triggerCode(root.Trigger)
	if err != nil {
		return err
	}
	if isAPI {
		if err := ValidateRequestID(root.RequestID); err != nil {
			return err
		}
	} else if root.RequestID != "" {
		return ErrInvalidRequestID
	}
	return nil
}

func validateNodeForInsert(node *NodeExecution) error {
	if node == nil || node.NodeExecutionID == "" || node.RootExecutionID == "" || node.NodePath == "" {
		return ErrInvalidIdentity
	}
	if node.NodeRetrySeq < 0 {
		return ErrInvalidIdentity
	}
	return ValidateTaskID(node.TaskID)
}

// Insert 在独立的主库事务中写入一行 Root 记录。
func (r *MySQLRootExecutionRepo) Insert(ctx context.Context, root *RootExecution) error {
	return WithMasterTx(ctx, func(tx *sql.Tx) error {
		return r.InsertTx(ctx, tx, root)
	})
}

// InsertTx 在调用方提供的主库事务中写入一行 Root 记录。
func (r *MySQLRootExecutionRepo) InsertTx(ctx context.Context, tx *sql.Tx, root *RootExecution) error {
	if err := validateRootForInsert(root); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, insertRootSQL,
		root.RootExecutionID,
		root.TaskID,
		string(root.Trigger),
		root.PlanTimeMs,
		root.RequestID,
		root.IdempotencyKey,
		root.RequestDigest,
		root.RequestDigestVersion,
		root.SnapshotID,
		root.TaskVersion,
		root.ShardID,
		string(root.Status),
		string(root.ConcurrencyPolicy),
		root.ConcurrencyDecision,
		root.BlockingRootID,
		root.QueueSeq,
		root.SkippedReason,
		boolToInt(root.CancelRequested),
		root.CancelRequestedAt,
		root.CancelReason,
		string(root.RetryKind),
		root.RetryOfRootID,
		root.RetryOfNodeExecutionID,
		root.RetryReason,
		root.CompensateOfRootID,
		root.ExpectedNodeCount,
		root.ResultCode,
		nullableString(root.ResultSummary),
		nullableString(root.LastError),
		root.CreatedAt,
		root.StartedAt,
		root.FinishedAt,
		root.UpdatedAt,
	)
	if err != nil {
		if classified := classifyRootDuplicate(err); classified != nil {
			if classified == ErrRootExecutionIDConflict {
				// 完全重复的行，MySQL 会优先报主键冲突。
				// 这里回查同一个二进制幂等键是否已存在；
				// 只有确实是同一个键才映射为设计中的幂等冲突，
				// 否则仍按主键冲突 fail-closed。
				if existing, lookupErr := GetByIdempotencyKeyTx(ctx, tx, root.IdempotencyKey, false); lookupErr == nil &&
					existing.RootExecutionID == root.RootExecutionID {
					return ErrIdempotencyKeyConflict
				}
			}
			return classified
		}
		return storeUnavailable("insert root execution", err)
	}
	metrics.RootCreated.WithLabelValues(string(root.Trigger)).Inc()
	if root.RetryKind != RetryKindNone {
		metrics.BusinessRetry.WithLabelValues(string(root.RetryKind)).Inc()
	}
	if root.Trigger == TriggerCompensate || root.CompensateOfRootID != "" {
		metrics.Compensate.Inc()
	}
	return nil
}

// Get 从可写主库读取一行 Root 记录。
func (r *MySQLRootExecutionRepo) Get(ctx context.Context, rootExecutionID string) (*RootExecution, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return scanRoot(conn.QueryRowContext(ctx, selectRootSQL+" WHERE root_execution_id = ?", rootExecutionID))
}

// GetTx 在调用方的事务中读取一行 Root 记录；forUpdate 为 true 时追加 FOR UPDATE。
func (r *MySQLRootExecutionRepo) GetTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) (*RootExecution, error) {
	query := selectRootSQL + " WHERE root_execution_id = ?"
	if forUpdate {
		query += " FOR UPDATE"
	}
	return scanRoot(tx.QueryRowContext(ctx, query, rootExecutionID))
}

// GetByIdempotencyKey 在主库上按精确的二进制幂等键读取已存在的 Root 记录。
func (r *MySQLRootExecutionRepo) GetByIdempotencyKey(ctx context.Context, key []byte) (*RootExecution, error) {
	if len(key) == 0 {
		return nil, ErrInvalidIdentity
	}
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return GetByIdempotencyKeyTx(ctx, conn, key, false)
}

// GetByIdempotencyKeyTx 是事务作用域内的精确二进制键读取。
// key 直接以 []byte 绑定，使 InnoDB 按字节比较而不受字符集排序规则影响。
func GetByIdempotencyKeyTx(ctx context.Context, q rowQuerier, key []byte, forUpdate bool) (*RootExecution, error) {
	if len(key) == 0 {
		return nil, ErrInvalidIdentity
	}
	query := selectRootSQL + " WHERE idempotency_key = ?"
	if forUpdate {
		query += " FOR UPDATE"
	}
	return scanRoot(q.QueryRowContext(ctx, query, key))
}

// GetByIdempotencyKeyTx 是精确二进制键读取的仓库方法形式。
func (r *MySQLRootExecutionRepo) GetByIdempotencyKeyTx(ctx context.Context, tx *sql.Tx, key []byte, forUpdate bool) (*RootExecution, error) {
	return GetByIdempotencyKeyTx(ctx, tx, key, forUpdate)
}

type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

type rowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
}

func scanRoot(row nodeScanner) (*RootExecution, error) {
	var (
		root            RootExecution
		trigger         string
		status          string
		policy          string
		retryKind       string
		cancelRequested int
		resultSummary   sql.NullString
		lastError       sql.NullString
	)
	err := row.Scan(
		&root.RootExecutionID,
		&root.TaskID,
		&trigger,
		&root.PlanTimeMs,
		&root.RequestID,
		&root.IdempotencyKey,
		&root.RequestDigest,
		&root.RequestDigestVersion,
		&root.SnapshotID,
		&root.TaskVersion,
		&root.ShardID,
		&status,
		&policy,
		&root.ConcurrencyDecision,
		&root.BlockingRootID,
		&root.QueueSeq,
		&root.SkippedReason,
		&cancelRequested,
		&root.CancelRequestedAt,
		&root.CancelReason,
		&retryKind,
		&root.RetryOfRootID,
		&root.RetryOfNodeExecutionID,
		&root.RetryReason,
		&root.CompensateOfRootID,
		&root.ExpectedNodeCount,
		&root.ResultCode,
		&resultSummary,
		&lastError,
		&root.CreatedAt,
		&root.StartedAt,
		&root.FinishedAt,
		&root.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, storeUnavailable("scan root execution", err)
	}
	root.Trigger = TriggerType(trigger)
	root.Status = RootStatus(status)
	root.ConcurrencyPolicy = ConcurrencyPolicy(policy)
	root.RetryKind = RetryKind(retryKind)
	root.CancelRequested = cancelRequested != 0
	root.ResultSummary = resultSummary.String
	root.LastError = lastError.String
	return &root, nil
}

// Insert 在独立的主库事务中写入一行 Node 记录（共享执行台账）。
func (r *MySQLNodeExecutionRepo) Insert(ctx context.Context, node *NodeExecution) error {
	return WithMasterTx(ctx, func(tx *sql.Tx) error {
		return r.InsertTx(ctx, tx, node)
	})
}

// InsertTx 在调用方提供的主库事务中写入一行 Node 记录。
func (r *MySQLNodeExecutionRepo) InsertTx(ctx context.Context, tx *sql.Tx, node *NodeExecution) error {
	if err := validateNodeForInsert(node); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, insertNodeSQL,
		node.NodeExecutionID,
		node.RootExecutionID,
		node.NodePath,
		node.NodeRetrySeq,
		node.SnapshotID,
		node.TaskID,
		string(node.Role),
		node.ShardID,
		string(node.Status),
		node.DispatchAttempt,
		boolToInt(node.DispatchUncertain),
		node.ExecutionToken,
		node.Owner,
		node.WorkerID,
		node.WorkerRunID,
		node.LeaseExpireAt,
		boolToInt(node.CancelRequested),
		node.CancelRequestedAt,
		node.CancelReason,
		node.ResultCode,
		nullableString(node.ResultSummary),
		node.OutputRef,
		nullableString(node.LastError),
		node.RetryOfNodeExecutionID,
		node.CreatedAt,
		node.DispatchedAt,
		node.StartedAt,
		node.FinishedAt,
		node.UpdatedAt,
	)
	if err != nil {
		if classified := classifyNodeDuplicate(err); classified != nil {
			return classified
		}
		return storeUnavailable("insert node execution", err)
	}
	return nil
}

// Get 从可写主库读取一行 Node 记录。
func (r *MySQLNodeExecutionRepo) Get(ctx context.Context, nodeExecutionID string) (*NodeExecution, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return scanNode(conn.QueryRowContext(ctx, selectNodeSQL+" WHERE node_execution_id = ?", nodeExecutionID))
}

// GetTx 在调用方的事务中读取一行 Node 记录；forUpdate 为 true 时追加 FOR UPDATE。
func (r *MySQLNodeExecutionRepo) GetTx(ctx context.Context, tx *sql.Tx, nodeExecutionID string, forUpdate bool) (*NodeExecution, error) {
	query := selectNodeSQL + " WHERE node_execution_id = ?"
	if forUpdate {
		query += " FOR UPDATE"
	}
	return scanNode(tx.QueryRowContext(ctx, query, nodeExecutionID))
}

// GetByPath 按 uk_node_path 唯一键读取一行 Node 记录。
func (r *MySQLNodeExecutionRepo) GetByPath(ctx context.Context, rootExecutionID, nodePath string, nodeRetrySeq int) (*NodeExecution, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return scanNode(conn.QueryRowContext(ctx,
		selectNodeSQL+" WHERE root_execution_id = ? AND node_path = ? AND node_retry_seq = ?",
		rootExecutionID, nodePath, nodeRetrySeq))
}

// ListByRoot 按 NodeExecutionID 排序，确定性地列出某个 Root 下的所有 Node 记录。
func (r *MySQLNodeExecutionRepo) ListByRoot(ctx context.Context, rootExecutionID string) ([]NodeExecution, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return listNodesByRoot(ctx, conn, rootExecutionID)
}

func listNodesByRoot(ctx context.Context, q rowsQuerier, rootExecutionID string) ([]NodeExecution, error) {
	rows, err := q.QueryContext(ctx, selectNodeSQL+" WHERE root_execution_id = ? ORDER BY node_execution_id ASC", rootExecutionID)
	if err != nil {
		return nil, storeUnavailable("query node executions", err)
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
		return nil, storeUnavailable("iterate node executions", err)
	}
	return nodes, nil
}

type nodeScanner interface {
	Scan(dest ...interface{}) error
}

func scanNode(row *sql.Row) (*NodeExecution, error) {
	node, err := scanNodeRows(row)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	return node, err
}

func scanNodeRows(scanner nodeScanner) (*NodeExecution, error) {
	var (
		node              NodeExecution
		role              string
		status            string
		dispatchUncertain int
		cancelRequested   int
		resultSummary     sql.NullString
		lastError         sql.NullString
	)
	err := scanner.Scan(
		&node.NodeExecutionID,
		&node.RootExecutionID,
		&node.NodePath,
		&node.NodeRetrySeq,
		&node.SnapshotID,
		&node.TaskID,
		&role,
		&node.ShardID,
		&status,
		&node.DispatchAttempt,
		&dispatchUncertain,
		&node.ExecutionToken,
		&node.Owner,
		&node.WorkerID,
		&node.WorkerRunID,
		&node.LeaseExpireAt,
		&cancelRequested,
		&node.CancelRequestedAt,
		&node.CancelReason,
		&node.ResultCode,
		&resultSummary,
		&node.OutputRef,
		&lastError,
		&node.RetryOfNodeExecutionID,
		&node.CreatedAt,
		&node.DispatchedAt,
		&node.StartedAt,
		&node.FinishedAt,
		&node.UpdatedAt,
	)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, err
		}
		return nil, storeUnavailable("scan node execution", err)
	}
	node.Role = NodeRole(role)
	node.Status = NodeStatus(status)
	node.DispatchUncertain = dispatchUncertain != 0
	node.CancelRequested = cancelRequested != 0
	node.ResultSummary = resultSummary.String
	node.LastError = lastError.String
	return &node, nil
}

// Activate 仅当库中已存的 token 严格更小时，才推进 crocodile_shard_fence.current_token，
// 同时记录 owner_node_id / owner_instance / activated_at。行不存在时执行插入。
// 该操作始终运行在可写 MySQL 主库上，任何 CAS 或插入失败都返回 false。
func (r *MySQLShardFenceRepo) Activate(ctx context.Context, shardID int, token uint64, ownerNode, ownerInstance string) (bool, error) {
	if shardID < 0 {
		return false, fmt.Errorf("execution: invalid shard id %d", shardID)
	}
	if token == 0 {
		return false, nil
	}
	activated := false
	err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		now := time.Now().UnixMilli()
		res, err := tx.ExecContext(ctx,
			`UPDATE crocodile_shard_fence
			 SET current_token = ?, owner_node_id = ?, owner_instance = ?, activated_at = ?, updated_at = ?
			 WHERE shard_id = ? AND current_token < ?`,
			token, ownerNode, ownerInstance, now, now, shardID, token)
		if err != nil {
			return storeUnavailable("activate shard fence", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return storeUnavailable("activate shard fence rows", err)
		}
		if n == 1 {
			activated = true
			return nil
		}
		if n != 0 {
			return fmt.Errorf("execution: unexpected shard fence update count %d", n)
		}

		var current uint64
		err = tx.QueryRowContext(ctx,
			`SELECT current_token FROM crocodile_shard_fence WHERE shard_id = ? FOR UPDATE`, shardID).Scan(&current)
		if err == nil {
			// 已存在的行 current_token >= 请求的 token。只有当同一个 owner
			// 之前已经激活过该 token（提交结果未知时的重试）才做精确回读确认，
			// 否则 fail-closed。
			activated, err = confirmExistingFence(ctx, tx, shardID, token, ownerNode, ownerInstance)
			return err
		}
		if err != sql.ErrNoRows {
			return storeUnavailable("read shard fence after CAS", err)
		}
		_, err = tx.ExecContext(ctx,
			`INSERT INTO crocodile_shard_fence
			 (shard_id, current_token, owner_node_id, owner_instance, activated_at, updated_at)
			 VALUES (?, ?, ?, ?, ?, ?)`,
			shardID, token, ownerNode, ownerInstance, now, now)
		if err != nil {
			if mysqlErr, ok := err.(*mysql.MySQLError); ok && mysqlErr.Number == 1062 {
				// 冲突：回读并仅确认「同一 owner、同一 token」的激活结果，
				// 绝不去认领其他 owner 更高的 token。
				activated, err = confirmExistingFence(ctx, tx, shardID, token, ownerNode, ownerInstance)
				return err
			}
			return storeUnavailable("insert shard fence", err)
		}
		activated = true
		return nil
	})
	if err != nil {
		metrics.FenceActivateFailure.WithLabelValues(metrics.ErrorType(err)).Inc()
		return false, err
	}
	if !activated {
		metrics.FenceActivateFailure.WithLabelValues("rejected").Inc()
		return false, nil
	}
	metrics.FenceActivateSuccess.Inc()
	return true, nil
}

func confirmExistingFence(ctx context.Context, tx *sql.Tx, shardID int, token uint64, ownerNode, ownerInstance string) (bool, error) {
	fence, err := GetShardFenceTx(ctx, tx, shardID, true)
	if err != nil {
		if err == ErrNotFound {
			return false, nil
		}
		return false, err
	}
	if fence.CurrentToken == token && fence.OwnerNodeID == ownerNode && fence.OwnerInstance == ownerInstance {
		return true, nil
	}
	return false, nil
}

// Get 从可写主库读取权威的 fence 行。
func (r *MySQLShardFenceRepo) Get(ctx context.Context, shardID int) (*ShardFence, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return GetShardFenceTx(ctx, conn, shardID, false)
}

// LockAndCheck 在事务中锁定该分片的 fence 行，并校验 token == current_token。
func (r *MySQLShardFenceRepo) LockAndCheck(ctx context.Context, tx *sql.Tx, shardID int, token uint64) error {
	fence, err := GetShardFenceTx(ctx, tx, shardID, true)
	if err != nil {
		if err == ErrNotFound {
			return ErrTokenNotActive
		}
		return err
	}
	switch {
	case token < fence.CurrentToken:
		metrics.StaleTokenRejected.WithLabelValues("mysql_fence").Inc()
		return ErrStaleFencingToken
	case token > fence.CurrentToken:
		metrics.FenceActivateFailure.WithLabelValues("token_not_active").Inc()
		return ErrTokenNotActive
	default:
		return nil
	}
}

// GetShardFenceTx 在调用方的事务中读取或锁定一行 fence 记录。
func GetShardFenceTx(ctx context.Context, q rowQuerier, shardID int, forUpdate bool) (*ShardFence, error) {
	query := `SELECT shard_id, current_token, owner_node_id, owner_instance, activated_at, updated_at
	          FROM crocodile_shard_fence WHERE shard_id = ?`
	if forUpdate {
		query += " FOR UPDATE"
	}
	var fence ShardFence
	err := q.QueryRowContext(ctx, query, shardID).Scan(
		&fence.ShardID,
		&fence.CurrentToken,
		&fence.OwnerNodeID,
		&fence.OwnerInstance,
		&fence.ActivatedAt,
		&fence.UpdatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, storeUnavailable("scan shard fence", err)
	}
	return &fence, nil
}

const selectRootSQL = `SELECT
	root_execution_id, task_id, trigger_type, plan_time_ms, request_id,
	idempotency_key, request_digest, request_digest_version, snapshot_id,
	task_version, shard_id, status, concurrency_policy, concurrency_decision,
	blocking_root_execution_id, queue_seq, skipped_reason, cancel_requested,
	cancel_requested_at, cancel_reason, retry_kind, retry_of_root_execution_id,
	retry_of_node_execution_id, retry_reason, compensate_of_root_execution_id,
	expected_node_count, result_code, result_summary, last_error,
	created_at, started_at, finished_at, updated_at
	FROM crocodile_task_execution`

const insertRootSQL = `INSERT INTO crocodile_task_execution (
	root_execution_id, task_id, trigger_type, plan_time_ms, request_id,
	idempotency_key, request_digest, request_digest_version, snapshot_id,
	task_version, shard_id, status, concurrency_policy, concurrency_decision,
	blocking_root_execution_id, queue_seq, skipped_reason, cancel_requested,
	cancel_requested_at, cancel_reason, retry_kind, retry_of_root_execution_id,
	retry_of_node_execution_id, retry_reason, compensate_of_root_execution_id,
	expected_node_count, result_code, result_summary, last_error,
	created_at, started_at, finished_at, updated_at
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`

const selectNodeSQL = `SELECT
	node_execution_id, root_execution_id, node_path, node_retry_seq,
	snapshot_id, task_id, role, shard_id, status, dispatch_attempt,
	dispatch_uncertain, execution_token, owner, worker_id, worker_run_id,
	lease_expire_at, cancel_requested, cancel_requested_at, cancel_reason,
	result_code, result_summary, output_ref, last_error,
	retry_of_node_execution_id, created_at, dispatched_at, started_at,
	finished_at, updated_at
	FROM crocodile_node_execution`

const insertNodeSQL = `INSERT INTO crocodile_node_execution (
	node_execution_id, root_execution_id, node_path, node_retry_seq,
	snapshot_id, task_id, role, shard_id, status, dispatch_attempt,
	dispatch_uncertain, execution_token, owner, worker_id, worker_run_id,
	lease_expire_at, cancel_requested, cancel_requested_at, cancel_reason,
	result_code, result_summary, output_ref, last_error,
	retry_of_node_execution_id, created_at, dispatched_at, started_at,
	finished_at, updated_at
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func nullableString(v string) interface{} {
	if v == "" {
		return nil
	}
	return v
}
