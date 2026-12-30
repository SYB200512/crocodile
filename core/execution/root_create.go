package execution

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"strings"
	"time"

	"github.com/labulaka521/crocodile/core/config"
)

const (
	defaultShardCount = 256

	concurrencyDecisionStarted = "started"
	concurrencyDecisionSkipped = "skipped"
	concurrencyDecisionQueued  = "queued"

	skippedReasonActiveRoot = "active_root_exists"

	rootCreateReadbackAttempts = 5
	rootCreateReadbackDelay    = 40 * time.Millisecond

	// Deadlock / lock wait timeout retry policy per design 7.6/18: roll back the
	// whole transaction and retry with bounded backoff and jitter.
	rootCreateDeadlockRetries   = 3
	rootCreateDeadlockMinDelay  = 50 * time.Millisecond
	rootCreateDeadlockMaxJitter = 150 * time.Millisecond
)

// RootCreator orchestrates the phase 5 batch 2 Root creation transaction:
// idempotency check, immutable Snapshot creation, TaskVersion binding,
// concurrency policy decision, Root persistence, Pending node expansion and
// post-commit readback verification.
type RootCreator struct {
	Roots     *MySQLRootExecutionRepo
	Snapshots *MySQLExecutionSnapshotRepo
	Nodes     *MySQLNodeExecutionRepo
}

// NewRootCreator returns a RootCreator backed by the MySQL primary repos.
func NewRootCreator() *RootCreator {
	return &RootCreator{
		Roots:     NewMySQLRootExecutionRepo(),
		Snapshots: NewMySQLExecutionSnapshotRepo(),
		Nodes:     NewMySQLNodeExecutionRepo(),
	}
}

// ShardOfTask derives the logical shard ID using the same CRC32 formula as the
// phase 4 sharder. ShardCount defaults to 256 when config is absent/zero.
func ShardOfTask(taskID string) int {
	count := defaultShardCount
	if config.CoreConf != nil && config.CoreConf.Schedule.ShardCount > 0 {
		count = config.CoreConf.Schedule.ShardCount
	}
	return int(crc32.ChecksumIEEE([]byte(taskID)) % uint32(count))
}

func validateRootCreatePolicy(policy ConcurrencyPolicy) (ConcurrencyPolicy, error) {
	if policy == "" {
		return PolicySkip, nil
	}
	switch policy {
	case PolicySkip, PolicyQueue, PolicyAllow:
		return policy, nil
	default:
		return "", fmt.Errorf("%w: unknown concurrency policy %q", ErrInvalidRequestParam, policy)
	}
}

// validateRootCreateKey performs all pre-transaction identity/digest checks:
// the idempotency frame must be exactly EncodeIdempotencyKeyV1(...) and the
// RootExecutionID is always derived from that same frame inside the service.
func validateRootCreateKey(key RootKey) (RootExecutionID string, policyTrigger error) {
	if err := ValidateTaskID(key.TaskID); err != nil {
		return "", err
	}
	switch key.Trigger {
	case TriggerManual, TriggerAuto:
	case TriggerRetry:
		if key.RetryOfRootExecutionID == "" {
			return "", fmt.Errorf("%w: retry root execution id is required", ErrInvalidRequestParam)
		}
		switch key.RetryKind {
		case RetryKindRoot:
			if key.RetryOfNodeExecutionID != "" {
				return "", fmt.Errorf("%w: root retry must not carry retry_of_node_execution_id", ErrInvalidRequestParam)
			}
		case RetryKindNode:
			if key.RetryOfNodeExecutionID == "" {
				return "", fmt.Errorf("%w: node retry requires retry_of_node_execution_id", ErrInvalidRequestParam)
			}
		default:
			return "", fmt.Errorf("%w: invalid retry_kind %q", ErrInvalidRequestParam, key.RetryKind)
		}
		if key.CompensateOfRootExecutionID != "" {
			return "", fmt.Errorf("%w: retry must not carry compensate_of_root_execution_id", ErrInvalidRequestParam)
		}
	case TriggerCompensate:
		if key.CompensateOfRootExecutionID == "" {
			return "", fmt.Errorf("%w: compensate_of_root_execution_id is required", ErrInvalidRequestParam)
		}
		if key.RetryKind != "" || key.RetryOfRootExecutionID != "" || key.RetryOfNodeExecutionID != "" {
			return "", fmt.Errorf("%w: compensate must not carry retry fields", ErrInvalidRequestParam)
		}
	default:
		return "", ErrInvalidTriggerType
	}
	expectedFrame, err := EncodeIdempotencyKeyV1(RootKey{
		TaskID:     key.TaskID,
		Trigger:    key.Trigger,
		PlanTimeMs: key.PlanTimeMs,
		RequestID:  key.RequestID,
	})
	if err != nil {
		return "", err
	}
	if len(key.IdempotencyKey) == 0 {
		if key.Trigger == TriggerAuto {
			return "", ErrInvalidIdentity
		}
		return "", ErrInvalidRequestID
	}
	if !bytes.Equal(expectedFrame, key.IdempotencyKey) {
		return "", fmt.Errorf("%w: idempotency frame does not match request identity", ErrInvalidIdentity)
	}
	if key.Trigger == TriggerAuto {
		if key.RequestDigest != "" || key.RequestDigestVersion != 0 {
			return "", fmt.Errorf("%w: auto trigger must not carry request_digest", ErrInvalidRequestDigest)
		}
	} else {
		if key.RequestDigestVersion != RequestDigestVersionV1 {
			return "", fmt.Errorf("%w: API trigger requires request_digest_version=1", ErrInvalidRequestDigest)
		}
		if err := validateDigestHex(key.RequestDigest); err != nil {
			return "", err
		}
		if key.Trigger == TriggerRetry || key.Trigger == TriggerCompensate {
			// Retry/compensate metadata is part of the v1 request digest; reject a
			// key whose metadata and digest are inconsistent instead of trusting
			// caller-supplied fields separately.
			expected, _, err := ComputeRequestDigest(RootKey{
				TaskID:    key.TaskID,
				Trigger:   key.Trigger,
				RequestID: key.RequestID,
			}, key.DigestInput())
			if err != nil {
				return "", err
			}
			if expected != key.RequestDigest {
				return "", fmt.Errorf("%w: request_digest does not match retry/compensate metadata", ErrInvalidRequestDigest)
			}
		}
	}
	return ComputeRootExecutionIDFromFrame(key.IdempotencyKey), nil
}

// verifyReadbackRoot validates that the persisted row matches the request
// identity/digest without modifying it. The incoming key.RequestDigest was
// recomputed by the API layer from the raw request before entering the
// transaction; here it is compared byte-for-byte against the stored digest
// using the stored version:
//   - API: version must be 1 (0 or unknown version fails closed with
//     ErrIdempotencyDigestVersionUnsupported), digest must match exactly;
//   - auto: version 0 + empty digest is consistent.
func verifyReadbackRoot(existing *RootExecution, key RootKey, rootID string) error {
	if existing == nil {
		return ErrNotFound
	}
	if rootID != "" && existing.RootExecutionID != rootID {
		return fmt.Errorf("%w: readback root id %s does not match %s",
			ErrRootExecutionIDConflict, existing.RootExecutionID, rootID)
	}
	if existing.TaskID != key.TaskID || existing.Trigger != key.Trigger {
		return fmt.Errorf("%w: stored root identity mismatch", ErrInvalidIdentity)
	}
	if key.Trigger != TriggerAuto && existing.RequestID != key.RequestID {
		return fmt.Errorf("%w: stored root request_id mismatch", ErrInvalidIdentity)
	}
	if len(key.IdempotencyKey) > 0 && !bytes.Equal(existing.IdempotencyKey, key.IdempotencyKey) {
		return fmt.Errorf("%w: stored idempotency key mismatch", ErrInvalidIdentity)
	}
	if existing.Trigger == TriggerAuto {
		if existing.RequestID != "" {
			return fmt.Errorf("%w: stored auto root has non-empty request_id", ErrInvalidIdentity)
		}
		if existing.RequestDigestVersion == 0 && existing.RequestDigest == "" {
			return nil
		}
		if existing.RequestDigestVersion == 0 || existing.RequestDigestVersion == RequestDigestVersionV1 {
			return ErrIdempotencyKeyConflict
		}
		return ErrIdempotencyDigestVersionUnsupported
	}
	switch existing.RequestDigestVersion {
	case RequestDigestVersionV1:
		if existing.RequestDigest != key.RequestDigest {
			return ErrIdempotencyKeyConflict
		}
		return nil
	case 0:
		return ErrIdempotencyDigestVersionUnsupported
	default:
		return ErrIdempotencyDigestVersionUnsupported
	}
}

// verifyRootSnapshotConsistency proves that a persisted Root is backed by the
// exact immutable Snapshot it references (design 7.6 step 6: read back both
// Root and Snapshot and verify identity/version consistency).
func verifyRootSnapshotConsistency(root *RootExecution, snap *ExecutionSnapshot) error {
	if root == nil || snap == nil {
		return fmt.Errorf("%w: missing root or snapshot", ErrSnapshotIncomplete)
	}
	if root.SnapshotID == "" || root.TaskVersion < 1 {
		return fmt.Errorf("%w: root %s has incomplete snapshot/version fields",
			ErrSnapshotIncomplete, root.RootExecutionID)
	}
	if snap.RootExecutionID != root.RootExecutionID ||
		snap.SnapshotID != root.SnapshotID ||
		snap.TaskID != root.TaskID ||
		snap.TaskVersion != root.TaskVersion {
		return fmt.Errorf("%w: snapshot %s does not match root %s",
			ErrSnapshotIncomplete, snap.SnapshotID, root.RootExecutionID)
	}
	cfg, err := snap.DecodeSnapshotConfig()
	if err != nil {
		return err
	}
	if cfg.RootTaskID != root.TaskID || cfg.RootTaskVersion != root.TaskVersion {
		return fmt.Errorf("%w: snapshot config does not match root %s",
			ErrSnapshotIncomplete, root.RootExecutionID)
	}
	return nil
}

func (c *RootCreator) verifyRootWithSnapshotTx(ctx context.Context, tx *sql.Tx, existing *RootExecution, key RootKey, rootID string, forUpdate bool) error {
	if err := verifyReadbackRoot(existing, key, rootID); err != nil {
		return err
	}
	snap, err := c.Snapshots.GetByRootIDTx(ctx, tx, existing.RootExecutionID, forUpdate)
	if err != nil {
		if errors.Is(err, ErrSnapshotNotFound) {
			return fmt.Errorf("%w: root %s has no snapshot", ErrSnapshotIncomplete, existing.RootExecutionID)
		}
		return err
	}
	return verifyRootSnapshotConsistency(existing, snap)
}

func (c *RootCreator) verifyRootWithSnapshot(ctx context.Context, existing *RootExecution, key RootKey, rootID string) error {
	if err := verifyReadbackRoot(existing, key, rootID); err != nil {
		return err
	}
	snap, err := c.Snapshots.GetByRootID(ctx, existing.RootExecutionID)
	if err != nil {
		if errors.Is(err, ErrSnapshotNotFound) {
			return fmt.Errorf("%w: root %s has no snapshot", ErrSnapshotIncomplete, existing.RootExecutionID)
		}
		return err
	}
	return verifyRootSnapshotConsistency(existing, snap)
}

func checkRepeatableReadTx(ctx context.Context, tx *sql.Tx) error {
	var level string
	err := tx.QueryRowContext(ctx, "SELECT @@session.transaction_isolation").Scan(&level)
	if err != nil {
		// MySQL 5.7 exposes the variable as tx_isolation.
		err = tx.QueryRowContext(ctx, "SELECT @@session.tx_isolation").Scan(&level)
		if err != nil {
			return storeUnavailable("check transaction isolation", err)
		}
	}
	if strings.ToLower(strings.TrimSpace(level)) != "repeatable-read" {
		return fmt.Errorf("%w: got %s", ErrUnsupportedIsolationLevel, level)
	}
	return nil
}

// checkTaskIDSessionModeTx fails closed when the session enables
// PAD_CHAR_TO_FULL_LENGTH: MySQL would silently pad CHAR(20) TaskIDs to 20
// characters, destroying the observable TaskID contract (design 7.2.5).
func checkTaskIDSessionModeTx(ctx context.Context, tx *sql.Tx) error {
	var mode sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT @@session.sql_mode").Scan(&mode); err != nil {
		return storeUnavailable("check session sql_mode", err)
	}
	if !mode.Valid {
		return fmt.Errorf("%w: @@session.sql_mode is NULL", ErrUnsupportedSQLMode)
	}
	for _, part := range strings.Split(mode.String, ",") {
		if strings.EqualFold(strings.TrimSpace(part), "PAD_CHAR_TO_FULL_LENGTH") {
			return fmt.Errorf("%w: @@session.sql_mode=%s", ErrUnsupportedSQLMode, mode.String)
		}
	}
	return nil
}

type concurrencyDecision struct {
	decision       string
	status         RootStatus
	blockingRootID string
	queueSeq       int64
	skippedReason  string
	createNodes    bool
	expectedCount  int
}

// findBlockingRootTx returns the active root that currently blocks a new Root
// for taskID, or ("", false) when no active root exists.
//
// Active roots are Pending/Queued/Running/Unknown. A directly active
// (non-queued) root always precedes queued roots, because queued roots can only
// be promoted after the directly active root reaches a terminal state. When
// only queued roots exist the queue head (smallest queue_seq) is the blocker.
// Timestamps are second-granular, so queue_seq/root_execution_id are used as
// deterministic tie breakers instead of relying on created_at alone.
func findBlockingRootTx(ctx context.Context, tx *sql.Tx, taskID string) (string, bool, error) {
	var blockingRootID string
	err := tx.QueryRowContext(ctx,
		"SELECT root_execution_id FROM crocodile_task_execution "+
			"WHERE task_id = ? AND status IN ('Pending','Running','Unknown') "+
			"ORDER BY created_at ASC, root_execution_id ASC LIMIT 1 FOR UPDATE",
		taskID).Scan(&blockingRootID)
	if err == nil {
		return blockingRootID, true, nil
	}
	if err != sql.ErrNoRows {
		return "", false, storeUnavailable("query active roots", err)
	}
	err = tx.QueryRowContext(ctx,
		"SELECT root_execution_id FROM crocodile_task_execution "+
			"WHERE task_id = ? AND status = 'Queued' "+
			"ORDER BY queue_seq ASC, created_at ASC, root_execution_id ASC LIMIT 1 FOR UPDATE",
		taskID).Scan(&blockingRootID)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, storeUnavailable("query queued roots", err)
	}
	return blockingRootID, true, nil
}

// decideConcurrencyTx computes the Root status/decision for a task under the
// caller's task_lock transaction. A locking read is used so the decision sees
// rows committed while waiting for the task lock rather than the transaction's
// older consistent view.
func decideConcurrencyTx(ctx context.Context, tx *sql.Tx, taskID string, policy ConcurrencyPolicy) (*concurrencyDecision, error) {
	if policy == PolicyAllow {
		// allow never depends on active roots; avoid taking row locks on them.
		return &concurrencyDecision{
			decision:    concurrencyDecisionStarted,
			status:      RootPending,
			createNodes: true,
		}, nil
	}
	blockingRootID, hasActive, err := findBlockingRootTx(ctx, tx, taskID)
	if err != nil {
		return nil, err
	}
	if !hasActive {
		return &concurrencyDecision{
			decision:    concurrencyDecisionStarted,
			status:      RootPending,
			createNodes: true,
		}, nil
	}
	switch policy {
	case PolicySkip:
		return &concurrencyDecision{
			decision:       concurrencyDecisionSkipped,
			status:         RootSkipped,
			blockingRootID: blockingRootID,
			skippedReason:  skippedReasonActiveRoot,
			createNodes:    false,
		}, nil
	case PolicyQueue:
		var maxSeq sql.NullInt64
		err := tx.QueryRowContext(ctx,
			"SELECT queue_seq FROM crocodile_task_execution WHERE task_id = ? "+
				"ORDER BY queue_seq DESC LIMIT 1 FOR UPDATE",
			taskID).Scan(&maxSeq)
		if err != nil && err != sql.ErrNoRows {
			return nil, storeUnavailable("query max queue_seq", err)
		}
		next := int64(1)
		if err == nil && maxSeq.Valid && maxSeq.Int64 >= next {
			next = maxSeq.Int64 + 1
		}
		return &concurrencyDecision{
			decision:       concurrencyDecisionQueued,
			status:         RootQueued,
			blockingRootID: blockingRootID,
			queueSeq:       next,
			createNodes:    false,
		}, nil
	default:
		return nil, fmt.Errorf("%w: unknown concurrency policy %q", ErrInvalidRequestParam, policy)
	}
}

func lockTaskRowTx(ctx context.Context, tx *sql.Tx, taskID string, now int64) error {
	// Prefer a direct exclusive locking read when the lock row already exists:
	// this avoids the shared-then-exclusive upgrade deadlock caused by
	// concurrent INSERT IGNORE duplicate checks on an existing row. Only a
	// missing row falls back to INSERT IGNORE (created once per task); races on
	// that first insert are handled by the deadlock retry in the caller.
	var locked string
	err := tx.QueryRowContext(ctx,
		"SELECT task_id FROM crocodile_task_lock WHERE task_id = ? FOR UPDATE", taskID).Scan(&locked)
	if err == nil {
		return nil
	}
	if err != sql.ErrNoRows {
		return storeUnavailable("lock task row", err)
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT IGNORE INTO crocodile_task_lock (task_id, updated_at) VALUES (?, ?)",
		taskID, now); err != nil {
		return storeUnavailable("ensure task lock row", err)
	}
	err = tx.QueryRowContext(ctx,
		"SELECT task_id FROM crocodile_task_lock WHERE task_id = ? FOR UPDATE", taskID).Scan(&locked)
	if err == sql.ErrNoRows {
		return fmt.Errorf("%w: task lock row for %s is missing", ErrExecutionStoreUnavailable, taskID)
	}
	if err != nil {
		return storeUnavailable("lock task row", err)
	}
	return nil
}

// ExpandRootNodes returns the fixed Pending node set for a normal Root
// (retry_kind=”), deriving each NodeExecutionID deterministically from the
// root ID, NodePath, TaskID and NodeRetrySeq=0. It is pure so the same logic
// can later be reused by queue promotion and retry creation inside a tx.
func ExpandRootNodes(rootID string, snapshotID string, shardID int, now int64, cfg *SnapshotConfig) ([]*NodeExecution, error) {
	if err := ValidateSnapshotConfig(cfg); err != nil {
		return nil, err
	}
	nodes := make([]*NodeExecution, 0, len(cfg.Nodes))
	for _, nc := range cfg.Nodes {
		node := &NodeExecution{
			NodeExecutionID: ComputeNodeExecutionID(rootID, nc.NodePath, nc.TaskID, 0),
			RootExecutionID: rootID,
			NodePath:        nc.NodePath,
			NodeRetrySeq:    0,
			SnapshotID:      snapshotID,
			TaskID:          nc.TaskID,
			Role:            nc.Role,
			ShardID:         shardID,
			Status:          NodePending,
			CreatedAt:       now,
			UpdatedAt:       now,
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

func buildCreatedRoot(key RootKey, rootID, snapshotID string, cfg *SnapshotConfig, policy ConcurrencyPolicy, decision *concurrencyDecision, now int64) *RootExecution {
	return &RootExecution{
		RootExecutionID:      rootID,
		TaskID:               key.TaskID,
		Trigger:              key.Trigger,
		PlanTimeMs:           key.PlanTimeMs,
		RequestID:            key.RequestID,
		IdempotencyKey:       key.IdempotencyKey,
		RequestDigest:        key.RequestDigest,
		RequestDigestVersion: key.RequestDigestVersion,
		SnapshotID:           snapshotID,
		TaskVersion:          cfg.RootTaskVersion,
		ShardID:              ShardOfTask(key.TaskID),
		Status:               decision.status,
		ConcurrencyPolicy:    policy,
		ConcurrencyDecision:  decision.decision,
		BlockingRootID:       decision.blockingRootID,
		QueueSeq:             decision.queueSeq,
		SkippedReason:        decision.skippedReason,
		RetryKind:                   key.RetryKind,
		RetryOfRootID:               key.RetryOfRootExecutionID,
		RetryOfNodeExecutionID:      key.RetryOfNodeExecutionID,
		RetryReason:                 key.Reason,
		CompensateOfRootID:          key.CompensateOfRootExecutionID,
		ExpectedNodeCount:           decision.expectedCount,
		CreatedAt:            now,
		UpdatedAt:            now,
	}
}

// readRootWithRetry reads a Root row by exact idempotency key with a short
// bounded retry loop (used after commit or after a unique-key race).
func (c *RootCreator) readRootWithRetry(ctx context.Context, key []byte) (*RootExecution, error) {
	var lastErr error
	for attempt := 0; attempt < rootCreateReadbackAttempts; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(rootCreateReadbackDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, fmt.Errorf("%w: readback cancelled: %v", ErrExecutionStoreUnavailable, ctx.Err())
			case <-timer.C:
			}
		}
		root, err := c.Roots.GetByIdempotencyKey(ctx, key)
		if err == nil {
			return root, nil
		}
		lastErr = err
		if !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrExecutionStoreUnavailable) {
			break
		}
	}
	return nil, lastErr
}

// CreateRootWithSnapshot creates a manual/auto Root atomically with its
// immutable Snapshot and, for non-queued/non-skipped decisions, all Pending
// nodes. It returns (root, created=true) on creation and (existingRoot,
// created=false) when the same idempotent request is replayed with a matching
// digest/version. Digest conflicts and unsupported stored digest versions are
// returned as the frozen sentinel errors.
//
// The MySQL uk_root_idempotency unique index remains the ultimate authority;
// the pre-insert consistent read is only an optimization. On duplicate key
// conflict the transaction is rolled back and the winner is read back on the
// primary after commit.
func (c *RootCreator) CreateRootWithSnapshot(ctx context.Context, key RootKey, policy ConcurrencyPolicy) (*RootExecution, bool, error) {
	rootID, err := validateRootCreateKey(key)
	if err != nil {
		return nil, false, err
	}
	policy, err = validateRootCreatePolicy(policy)
	if err != nil {
		return nil, false, err
	}
	for attempt := 0; ; attempt++ {
		root, created, err := c.createRootOnce(ctx, key, policy, rootID)
		if err == nil {
			return root, created, nil
		}
		if !errors.Is(err, ErrExecutionDeadlock) || attempt >= rootCreateDeadlockRetries {
			return nil, false, err
		}
		if waitErr := waitRootCreateDeadlockBackoff(ctx); waitErr != nil {
			return nil, false, fmt.Errorf("%w: deadlock retry cancelled: %v", err, waitErr)
		}
	}
}

func waitRootCreateDeadlockBackoff(ctx context.Context) error {
	delay := rootCreateDeadlockMinDelay +
		time.Duration(rand.Int63n(int64(rootCreateDeadlockMaxJitter)))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// createRootOnce executes one bounded attempt of the Root creation transaction.
// The caller retries the whole attempt on ErrExecutionDeadlock; every attempt
// revalidates identity and re-reads the task tree under a fresh RR view.
func (c *RootCreator) createRootOnce(ctx context.Context, key RootKey, policy ConcurrencyPolicy, rootID string) (*RootExecution, bool, error) {
	var (
		existingRoot *RootExecution
		createdRoot  *RootExecution
	)
	err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		if err := checkRepeatableReadTx(ctx, tx); err != nil {
			return err
		}
		if err := checkTaskIDSessionModeTx(ctx, tx); err != nil {
			return err
		}
		// 1) Idempotency lookup inside the transaction (consistent read).
		existing, lookupErr := GetByIdempotencyKeyTx(ctx, tx, key.IdempotencyKey, false)
		if lookupErr == nil {
			if err := c.verifyRootWithSnapshotTx(ctx, tx, existing, key, rootID, false); err != nil {
				return err
			}
			existingRoot = existing
			return nil
		}
		if !errors.Is(lookupErr, ErrNotFound) {
			return lookupErr
		}

		// 2) Read the task tree through the transaction's single RR snapshot.
		cfg, err := BuildSnapshotConfigFromTaskTreeTx(ctx, tx, key.TaskID, policy)
		if err != nil {
			return err
		}
		now := time.Now().Unix()

		// 3) Serialize same-task concurrency decisions on crocodile_task_lock
		// (never on crocodile_task, to keep the snapshot read view pure).
		if err := lockTaskRowTx(ctx, tx, key.TaskID, now); err != nil {
			return err
		}
		// After waiting for the task lock, another same-key transaction may
		// have committed. The RR consistent read above cannot see it, so use a
		// locking (current) read before inserting anything.
		rechecked, recheckErr := GetByIdempotencyKeyTx(ctx, tx, key.IdempotencyKey, true)
		if recheckErr == nil {
			if err := c.verifyRootWithSnapshotTx(ctx, tx, rechecked, key, rootID, true); err != nil {
				return err
			}
			existingRoot = rechecked
			return nil
		}
		if !errors.Is(recheckErr, ErrNotFound) {
			return recheckErr
		}
		// P5: validate retry/compensate targets under the task lock using
		// current locking reads so stale RR state cannot bypass eligibility.
		var (
			sourceRoot       *RootExecution
			retryNode        *NodeExecution
			sourceNodesByPath map[string]*NodeExecution
		)
		switch key.Trigger {
		case TriggerRetry:
			sourceRoot, err = c.Roots.GetTx(ctx, tx, key.RetryOfRootExecutionID, true)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					return fmt.Errorf("%w: source root %s not found", ErrRetryTargetNotEligible, key.RetryOfRootExecutionID)
				}
				return err
			}
			if sourceRoot.TaskID != key.TaskID {
				return fmt.Errorf("%w: source root task mismatch", ErrRetryTargetNotEligible)
			}
			srcSnap, err := c.Snapshots.GetByRootIDTx(ctx, tx, sourceRoot.RootExecutionID, false)
			if err != nil {
				return err
			}
			srcCfg, err := srcSnap.DecodeSnapshotConfig()
			if err != nil {
				return err
			}
			cfg = srcCfg
			switch key.RetryKind {
			case RetryKindNode:
				retryNode, err = c.Nodes.GetTx(ctx, tx, key.RetryOfNodeExecutionID, true)
				if err != nil {
					if errors.Is(err, ErrNotFound) {
						return fmt.Errorf("%w: retry node %s not found", ErrRetryTargetNotEligible, key.RetryOfNodeExecutionID)
					}
					return err
				}
				if retryNode.RootExecutionID != sourceRoot.RootExecutionID {
					return fmt.Errorf("%w: retry node does not belong to source root", ErrRetryTargetNotEligible)
				}
				if retryNode.Status != NodeFailed && retryNode.Status != NodeUnknown && retryNode.Status != NodeCanceled {
					return fmt.Errorf("%w: node status %s is not retryable", ErrRetryTargetNotEligible, retryNode.Status)
				}
			case RetryKindRoot:
				sourceNodes, err := listNodesByRootTx(ctx, tx, sourceRoot.RootExecutionID, false)
				if err != nil {
					return err
				}
				sourceNodesByPath = make(map[string]*NodeExecution, len(sourceNodes))
				for i := range sourceNodes {
					sourceNodesByPath[sourceNodes[i].NodePath] = sourceNodes[i]
				}
			}
		case TriggerCompensate:
			sourceRoot, err = c.Roots.GetTx(ctx, tx, key.CompensateOfRootExecutionID, true)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					return fmt.Errorf("%w: compensate source root %s not found", ErrCompensateTargetNotEligible, key.CompensateOfRootExecutionID)
				}
				return err
			}
			if sourceRoot.TaskID != key.TaskID {
				return fmt.Errorf("%w: compensate source root task mismatch", ErrCompensateTargetNotEligible)
			}
			switch sourceRoot.Status {
			case RootSucceeded, RootFailed, RootCanceled:
			default:
				return fmt.Errorf("%w: source root status %s is not compensable", ErrCompensateTargetNotEligible, sourceRoot.Status)
			}
		}

		decision, err := decideConcurrencyTx(ctx, tx, key.TaskID, policy)
		if err != nil {
			return err
		}

		snapshotID, err := NewUUIDv4()
		if err != nil {
			return storeUnavailable("generate snapshot id", err)
		}
		sourceSnapshotID := ""
		if key.Trigger == TriggerRetry && sourceRoot != nil {
			sourceSnapshotID = sourceRoot.SnapshotID
		}
		snap, err := NewUnsavedSnapshot(rootID, snapshotID, sourceSnapshotID, now, cfg)
		if err != nil {
			return err
		}
		shardID := ShardOfTask(key.TaskID)

		var nodes []*NodeExecution
		if decision.createNodes {
			switch key.Trigger {
			case TriggerRetry:
				if key.RetryKind == RetryKindNode {
					nc, ok := findSnapshotNode(cfg, retryNode.NodePath)
					if !ok {
						return fmt.Errorf("%w: retry node path missing from snapshot", ErrSnapshotIncomplete)
					}
					node := newRetryNode(rootID, snapshotID, shardID, now, nc, retryNode.NodeRetrySeq+1, retryNode.NodeExecutionID)
					nodes = []*NodeExecution{node}
				} else {
					nodes, err = expandRetryRootNodes(rootID, snapshotID, shardID, now, cfg, sourceNodesByPath)
					if err != nil {
						return err
					}
				}
			default:
				nodes, err = ExpandRootNodes(rootID, snapshotID, shardID, now, cfg)
				if err != nil {
					return err
				}
			}
			decision.expectedCount = len(nodes)
		} else {
			decision.expectedCount = 0
		}

		root := buildCreatedRoot(key, rootID, snapshotID, cfg, policy, decision, now)
		root.ShardID = shardID
		root.SnapshotID = snapshotID
		root.ExpectedNodeCount = decision.expectedCount

		if err := c.Snapshots.InsertTx(ctx, tx, snap, cfg); err != nil {
			return err
		}
		if err := c.Roots.InsertTx(ctx, tx, root); err != nil {
			return err
		}
		for _, node := range nodes {
			if err := c.Nodes.InsertTx(ctx, tx, node); err != nil {
				return err
			}
		}
		createdRoot = root
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrIdempotencyKeyConflict) ||
			errors.Is(err, ErrSnapshotConflict) ||
			errors.Is(err, ErrRootExecutionIDConflict) {
			// Another transaction may have inserted the same idempotent Root
			// and won. Rollback happened in WithMasterTx; read back the winner
			// on the primary and verify Root + Snapshot digest/version/identity.
			winner, readErr := c.readRootWithRetry(ctx, key.IdempotencyKey)
			if readErr != nil {
				if errors.Is(err, ErrIdempotencyKeyConflict) && errors.Is(readErr, ErrNotFound) {
					return nil, false, fmt.Errorf("%w: idempotency conflict readback found no root: %v",
						ErrExecutionStoreUnavailable, readErr)
				}
				if errors.Is(readErr, ErrNotFound) {
					return nil, false, err
				}
				return nil, false, fmt.Errorf("%w: conflict readback failed: %v",
					ErrExecutionStoreUnavailable, readErr)
			}
			if verifyErr := c.verifyRootWithSnapshot(ctx, winner, key, rootID); verifyErr != nil {
				return nil, false, verifyErr
			}
			return winner, false, nil
		}
		if errors.Is(err, errTxCommitOutcomeUnknown) {
			// COMMIT returned an error but MySQL may already have committed.
			// Confirm the durable outcome on the primary before reporting.
			readback, readErr := c.readRootWithRetry(ctx, key.IdempotencyKey)
			if readErr != nil {
				if errors.Is(readErr, ErrNotFound) {
					// No committed row: fail closed; the caller may retry the
					// same idempotent request safely.
					return nil, false, err
				}
				return nil, false, fmt.Errorf("%w: commit outcome reconciliation failed: %v",
					err, readErr)
			}
			if verifyErr := c.verifyRootWithSnapshot(ctx, readback, key, rootID); verifyErr != nil {
				return nil, false, verifyErr
			}
			// A matching random SnapshotID proves this transaction's insert
			// committed; otherwise another racing creator is the winner.
			created := createdRoot != nil &&
				readback.SnapshotID == createdRoot.SnapshotID &&
				readback.CreatedAt == createdRoot.CreatedAt &&
				readback.TaskVersion == createdRoot.TaskVersion
			return readback, created, nil
		}
		return nil, false, err
	}
	if existingRoot != nil {
		return existingRoot, false, nil
	}
	if createdRoot == nil {
		return nil, false, fmt.Errorf("%w: root creation finished without result", ErrExecutionStoreUnavailable)
	}
	// Post-commit readback: never report success from an unconfirmed local row.
	readback, err := c.readRootWithRetry(ctx, key.IdempotencyKey)
	if err != nil {
		return nil, false, fmt.Errorf("%w: post-commit readback failed: %v",
			ErrExecutionStoreUnavailable, err)
	}
	if err := c.verifyRootWithSnapshot(ctx, readback, key, rootID); err != nil {
		return nil, false, err
	}
	if readback.SnapshotID != createdRoot.SnapshotID ||
		readback.CreatedAt != createdRoot.CreatedAt ||
		readback.TaskVersion != createdRoot.TaskVersion {
		return nil, false, fmt.Errorf("%w: post-commit root differs from committed transaction",
			ErrSnapshotIncomplete)
	}
	return readback, true, nil
}
