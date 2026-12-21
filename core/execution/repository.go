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

// RootExecutionRepository persists crocodile_task_execution rows and is the
// atomic authority for idempotency via uk_root_idempotency.
type RootExecutionRepository interface {
	Insert(ctx context.Context, root *RootExecution) error
	InsertTx(ctx context.Context, tx *sql.Tx, root *RootExecution) error
	Get(ctx context.Context, rootExecutionID string) (*RootExecution, error)
	GetTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) (*RootExecution, error)
	GetByIdempotencyKey(ctx context.Context, key []byte) (*RootExecution, error)
	GetByIdempotencyKeyTx(ctx context.Context, tx *sql.Tx, key []byte, forUpdate bool) (*RootExecution, error)
	RequestRootCancel(ctx context.Context, rootExecutionID, reason string) (bool, error)
}

// NodeExecutionRepository persists crocodile_node_execution, which is also the
// shared Worker execution ledger.
type NodeExecutionRepository interface {
	Insert(ctx context.Context, node *NodeExecution) error
	InsertTx(ctx context.Context, tx *sql.Tx, node *NodeExecution) error
	Get(ctx context.Context, nodeExecutionID string) (*NodeExecution, error)
	GetTx(ctx context.Context, tx *sql.Tx, nodeExecutionID string, forUpdate bool) (*NodeExecution, error)
	GetByPath(ctx context.Context, rootExecutionID, nodePath string, nodeRetrySeq int) (*NodeExecution, error)
	ListByRoot(ctx context.Context, rootExecutionID string) ([]NodeExecution, error)
	DispatchNode(ctx context.Context, nodeExecutionID string, ownerToken uint64, owner, preferredWorker string) (bool, error)
	RedispatchNode(ctx context.Context, nodeExecutionID string, ownerToken uint64, preferredWorker string) (bool, error)
	// Worker shared execution ledger (phase 5 batch 4).
	AcceptNode(ctx context.Context, req NodeAcceptRequest) (AcceptDecision, error)
	ResolveAcceptCommit(ctx context.Context, req NodeAcceptRequest) (AcceptDecision, error)
	FinishNode(ctx context.Context, req NodeFinishRequest) (bool, error)
	RenewNodeLease(ctx context.Context, nodeExecutionID, workerID, workerRunID string, token uint64, leaseExpireAt int64) (bool, error)
	RequestNodeCancel(ctx context.Context, nodeExecutionID, reason string) (bool, error)
	CancelNodeExecution(ctx context.Context, req NodeCancelRequest) (NodeCancelResult, error)
	MarkExpiredLeases(ctx context.Context, nowMs int64) (int64, error)
	MarkWorkerInterrupted(ctx context.Context, workerID, newRunID string) (int64, error)
}

// ShardFenceRepository persists and locks crocodile_shard_fence on the MySQL
// primary. It is never backed by a read replica or local cache.
type ShardFenceRepository interface {
	Activate(ctx context.Context, shardID int, token uint64, ownerNode, ownerInstance string) (bool, error)
	Get(ctx context.Context, shardID int) (*ShardFence, error)
	LockAndCheck(ctx context.Context, tx *sql.Tx, shardID int, token uint64) error
}

// MySQLRootExecutionRepo is the MySQL primary implementation.
type MySQLRootExecutionRepo struct{}

// NewMySQLRootExecutionRepo creates a Root repository.
func NewMySQLRootExecutionRepo() *MySQLRootExecutionRepo { return &MySQLRootExecutionRepo{} }

// MySQLNodeExecutionRepo is the MySQL primary implementation.
type MySQLNodeExecutionRepo struct{}

// NewMySQLNodeExecutionRepo creates a Node repository.
func NewMySQLNodeExecutionRepo() *MySQLNodeExecutionRepo { return &MySQLNodeExecutionRepo{} }

// MySQLShardFenceRepo is the MySQL primary implementation.
type MySQLShardFenceRepo struct{}

// NewMySQLShardFenceRepo creates a Shard fence repository.
func NewMySQLShardFenceRepo() *MySQLShardFenceRepo { return &MySQLShardFenceRepo{} }

// WithMasterTx runs fn in a transaction on the configured MySQL connection
// after confirming the connection is not read-only. Any failure or commit
// error rolls back or leaves the transaction uncommitted (fail-closed).
func WithMasterTx(ctx context.Context, fn func(tx *sql.Tx) error) (err error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	// Explicitly mark the next transaction as READ WRITE on the same pinned
	// primary connection checked above, so locking reads and writes cannot be
	// silently routed to a read-only session (design 9.6).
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
		// Mark commit failures explicitly: the server may have committed the
		// transaction even though the client never received the response.
		// Callers that read back by durable identity must reconcile before
		// reporting failure (design 7.6 / test 38).
		return fmt.Errorf("%w: %w", storeUnavailable("commit transaction", err), errTxCommitOutcomeUnknown)
	}
	return nil
}

// errTxCommitOutcomeUnknown marks errors returned by COMMIT where the client
// cannot determine whether MySQL committed or rolled back the transaction.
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
	// Primary key duplicate or any unexpected duplicate on this table must not
	// be silently merged; fail closed.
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

// Insert writes a Root row in its own master transaction.
func (r *MySQLRootExecutionRepo) Insert(ctx context.Context, root *RootExecution) error {
	return WithMasterTx(ctx, func(tx *sql.Tx) error {
		return r.InsertTx(ctx, tx, root)
	})
}

// InsertTx writes a Root row in the caller's master transaction.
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
				// MySQL reports the PRIMARY key first for an exact duplicate row.
				// Confirm whether the same binary idempotency key already exists;
				// only a true key match maps to the designed idempotency conflict,
				// otherwise the primary collision remains fail-closed.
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

// Get reads a Root row from the writable primary.
func (r *MySQLRootExecutionRepo) Get(ctx context.Context, rootExecutionID string) (*RootExecution, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return scanRoot(conn.QueryRowContext(ctx, selectRootSQL+" WHERE root_execution_id = ?", rootExecutionID))
}

// GetTx reads a Root row in the caller's transaction; forUpdate adds FOR UPDATE.
func (r *MySQLRootExecutionRepo) GetTx(ctx context.Context, tx *sql.Tx, rootExecutionID string, forUpdate bool) (*RootExecution, error) {
	query := selectRootSQL + " WHERE root_execution_id = ?"
	if forUpdate {
		query += " FOR UPDATE"
	}
	return scanRoot(tx.QueryRowContext(ctx, query, rootExecutionID))
}

// GetByIdempotencyKey reads an existing Root by exact binary key on the primary.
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

// GetByIdempotencyKeyTx is the transaction-scoped exact binary-key read.
// key is bound directly as []byte so InnoDB compares bytes without collation.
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

// GetByIdempotencyKeyTx is the repository method form of the exact binary read.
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

// Insert writes a Node row (shared ledger) in its own master transaction.
func (r *MySQLNodeExecutionRepo) Insert(ctx context.Context, node *NodeExecution) error {
	return WithMasterTx(ctx, func(tx *sql.Tx) error {
		return r.InsertTx(ctx, tx, node)
	})
}

// InsertTx writes a Node row in the caller's master transaction.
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

// Get reads a Node row from the writable primary.
func (r *MySQLNodeExecutionRepo) Get(ctx context.Context, nodeExecutionID string) (*NodeExecution, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return scanNode(conn.QueryRowContext(ctx, selectNodeSQL+" WHERE node_execution_id = ?", nodeExecutionID))
}

// GetTx reads a Node row in the caller's transaction; forUpdate adds FOR UPDATE.
func (r *MySQLNodeExecutionRepo) GetTx(ctx context.Context, tx *sql.Tx, nodeExecutionID string, forUpdate bool) (*NodeExecution, error) {
	query := selectNodeSQL + " WHERE node_execution_id = ?"
	if forUpdate {
		query += " FOR UPDATE"
	}
	return scanNode(tx.QueryRowContext(ctx, query, nodeExecutionID))
}

// GetByPath reads a Node by uk_node_path.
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

// ListByRoot lists all nodes of a Root deterministically by NodeExecutionID.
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

// Activate advances crocodile_shard_fence.current_token only when the stored
// token is strictly lower. Missing rows are inserted. It always runs on the
// writable MySQL primary and returns false on any CAS/insert failure.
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
			// Existing row has current_token >= requested token. Confirm by
			// exact read only when the same owner already activated this token
			// (commit-result-unknown retry); otherwise fail-closed.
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
				// Conflict: read back and confirm only an exact same-owner/token
				// activation, never claim another owner's higher token.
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

// Get reads the authoritative fence row from the writable primary.
func (r *MySQLShardFenceRepo) Get(ctx context.Context, shardID int) (*ShardFence, error) {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return GetShardFenceTx(ctx, conn, shardID, false)
}

// LockAndCheck locks the shard fence row in tx and verifies token == current.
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

// GetShardFenceTx reads or locks a fence row in the caller's transaction.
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
