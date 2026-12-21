package execution

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
)

// reinitCurrentBatch2DB points the package-level db handle at the currently
// selected batch-2 test database with a different driver or pool size.
func reinitCurrentBatch2DB(t *testing.T, driverName string, maxOpen int) {
	t.Helper()
	conn, err := db.GetConn(context.Background())
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	var dbName string
	if err := conn.QueryRowContext(context.Background(), "SELECT DATABASE()").Scan(&dbName); err != nil {
		_ = conn.Close()
		t.Fatalf("query DATABASE() error = %v", err)
	}
	_ = conn.Close()
	baseCfg, err := mysql.ParseDSN(os.Getenv(testMySQLDSNEnv))
	if err != nil {
		t.Fatalf("mysql.ParseDSN() error = %v", err)
	}
	cfg := *baseCfg
	cfg.DBName = dbName
	if err := db.NewDb(
		db.Drivename(driverName),
		db.Dsn(cfg.FormatDSN()),
		db.MaxIdleConnection(maxOpen),
		db.MaxOpenConnection(maxOpen),
	); err != nil {
		t.Fatalf("db.NewDb(%s) error = %v", driverName, err)
	}
}

// waitForLockWaitCount waits until at least want sessions are blocked on
// InnoDB row locks. It uses performance_schema so the test is deterministic.
func waitForLockWaitCount(t *testing.T, conn *sql.Conn, want int) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var n int
		err := conn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM performance_schema.data_lock_waits").Scan(&n)
		if err == nil && n >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d lock waiters after timeout (err=%v), want >= %d", n, err, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// Fault-injecting driver wrapping the real MySQL driver. Only Commit is
// intercepted; all SQL executes against real MySQL. It simulates the response
// to COMMIT being lost after MySQL applied it, or a connection loss that causes
// MySQL to roll back before commit is applied.
// ---------------------------------------------------------------------------

type commitFaultFunc func(driver.Tx) error

var commitFaultHook atomic.Value // commitFaultFunc

type commitFaultDriver struct{}

func (commitFaultDriver) Open(dsn string) (driver.Conn, error) {
	c, err := (mysql.MySQLDriver{}).Open(dsn)
	if err != nil {
		return nil, err
	}
	return &commitFaultConn{Conn: c}, nil
}

type commitFaultConn struct {
	driver.Conn
}

func (c *commitFaultConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	bt, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, errors.New("underlying driver does not implement driver.ConnBeginTx")
	}
	tx, err := bt.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &commitFaultTx{Tx: tx}, nil
}

func (c *commitFaultConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *commitFaultConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if e, ok := c.Conn.(driver.ExecerContext); ok {
		return e.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *commitFaultConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if q, ok := c.Conn.(driver.QueryerContext); ok {
		return q.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *commitFaultConn) CheckNamedValue(nv *driver.NamedValue) error {
	if ch, ok := c.Conn.(driver.NamedValueChecker); ok {
		return ch.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

type commitFaultTx struct {
	driver.Tx
}

func (t *commitFaultTx) Commit() error {
	if f, ok := commitFaultHook.Load().(commitFaultFunc); ok && f != nil {
		return f(t.Tx)
	}
	return t.Tx.Commit()
}

func init() {
	sql.Register("mysql-commit-fault", commitFaultDriver{})
}

// TestReviewSnapshotTaskVersionConsistencyAcrossConcurrentChangeTask verifies
// that a ChangeTask-style transaction (single tx: lock row + increment version
// + update config/tree fields) can commit while Root creation is blocked after
// building the Snapshot config. Root creation must keep the complete old tree
// from one RR read view (design 7.6), never a mixed parent/master/child version.
func TestReviewSnapshotTaskVersionConsistencyAcrossConcurrentChangeTask(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn) // parent 90 v2, root 100 v3 (parent 90, child 200), child 200 v1

	if _, err := conn.ExecContext(ctx,
		"INSERT INTO crocodile_task_lock (task_id, updated_at) VALUES ('100', 1)"); err != nil {
		t.Fatalf("insert task_lock row error = %v", err)
	}

	lockConn := mustConn(t)
	defer lockConn.Close()
	lockTx, err := lockConn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("lock BeginTx error = %v", err)
	}
	var lockedTask string
	if err := lockTx.QueryRowContext(ctx,
		"SELECT task_id FROM crocodile_task_lock WHERE task_id = '100' FOR UPDATE").Scan(&lockedTask); err != nil {
		t.Fatalf("lock task row error = %v", err)
	}

	creator := NewRootCreator()
	key := manualRootKey(t, "100", "req-version-old-view")
	type result struct {
		root *RootExecution
		err  error
	}
	done := make(chan result, 1)
	go func() {
		root, _, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
		done <- result{root: root, err: err}
	}()

	// Root creation has now read the task tree and is waiting on task_lock.
	waitForLockWaitCount(t, conn, 1)

	// Simulate ChangeTask committing while Root creation waits on task_lock.
	// This mirrors model.ChangeTask: one tx locking the task row, updating
	// config/tree fields and incrementing version conditionally.
	changeConn := mustConn(t)
	defer changeConn.Close()
	changeTx, err := changeConn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("change BeginTx error = %v", err)
	}
	var oldVersion int64
	if err := changeTx.QueryRowContext(ctx,
		"SELECT version FROM crocodile_task WHERE id = '100' FOR UPDATE").Scan(&oldVersion); err != nil {
		t.Fatalf("select task version error = %v", err)
	}
	if oldVersion != 3 {
		t.Fatalf("initial root version = %d, want 3", oldVersion)
	}
	changeRes, err := changeTx.ExecContext(ctx,
		`UPDATE crocodile_task
		 SET name = 'root-v2', taskData = '{"command":"echo root v2"}', childTaskIds = '',
		     version = version + 1, updateTime = updateTime + 1
		 WHERE id = '100' AND version = ?`, oldVersion)
	if err != nil {
		t.Fatalf("change task update error = %v", err)
	}
	if n, _ := changeRes.RowsAffected(); n != 1 {
		t.Fatalf("change task rows affected = %d, want 1", n)
	}
	if err := changeTx.Commit(); err != nil {
		t.Fatalf("change task commit error = %v", err)
	}

	// ChangeTask committed while Root creation is still blocked on task_lock.
	if err := lockTx.Rollback(); err != nil {
		t.Fatalf("release task lock error = %v", err)
	}

	res := <-done
	if res.err != nil {
		t.Fatalf("root creation error = %v", res.err)
	}
	root := res.root
	if root.TaskVersion != 3 {
		t.Fatalf("root.TaskVersion = %d, want 3 (the complete pre-change RR snapshot)", root.TaskVersion)
	}

	snapRepo := NewMySQLExecutionSnapshotRepo()
	snap, err := snapRepo.GetByRootID(ctx, root.RootExecutionID)
	if err != nil {
		t.Fatalf("GetByRootID() error = %v", err)
	}
	cfg, err := snap.DecodeSnapshotConfig()
	if err != nil {
		t.Fatalf("DecodeSnapshotConfig() error = %v", err)
	}
	if snap.TaskVersion != 3 || cfg.RootTaskVersion != 3 || len(cfg.Nodes) != 3 {
		t.Fatalf("old snapshot mixes versions/nodes: snapVersion=%d cfgVersion=%d nodes=%d",
			snap.TaskVersion, cfg.RootTaskVersion, len(cfg.Nodes))
	}
	if cfg.Nodes[0].TaskVersion != 2 || cfg.Nodes[1].TaskVersion != 3 || cfg.Nodes[2].TaskVersion != 1 ||
		cfg.Nodes[1].Name != "root" || string(cfg.Nodes[1].TaskData) != `{"command":"echo root"}` {
		t.Fatalf("old snapshot nodes are not the complete old tree: %+v", cfg.Nodes)
	}

	// The live task row is already at the new version/config.
	var liveVersion int64
	var liveName, liveData string
	if err := conn.QueryRowContext(ctx,
		"SELECT version, name, taskData FROM crocodile_task WHERE id = '100'").
		Scan(&liveVersion, &liveName, &liveData); err != nil {
		t.Fatalf("query live task error = %v", err)
	}
	if liveVersion != 4 || liveName != "root-v2" || liveData != `{"command":"echo root v2"}` {
		t.Fatalf("live task = v%d %q %q, want v4 root-v2 new data", liveVersion, liveName, liveData)
	}

	// A subsequent Root must observe the complete new tree/version.
	key2 := manualRootKey(t, "100", "req-version-new-view")
	root2, created2, err := creator.CreateRootWithSnapshot(ctx, key2, PolicySkip)
	if err != nil {
		t.Fatalf("second root creation error = %v", err)
	}
	if !created2 || root2.TaskVersion != 4 {
		t.Fatalf("second root created=%v version=%d, want true/4", created2, root2.TaskVersion)
	}
	snap2, err := snapRepo.GetByRootID(ctx, root2.RootExecutionID)
	if err != nil {
		t.Fatalf("second GetByRootID() error = %v", err)
	}
	cfg2, err := snap2.DecodeSnapshotConfig()
	if err != nil {
		t.Fatalf("second DecodeSnapshotConfig() error = %v", err)
	}
	// childTaskIds cleared, parentTaskIds still 90: parent/0/90 + master/100.
	if len(cfg2.Nodes) != 2 || cfg2.Nodes[0].TaskVersion != 2 || cfg2.Nodes[1].TaskVersion != 4 ||
		cfg2.Nodes[1].Name != "root-v2" || string(cfg2.Nodes[1].TaskData) != `{"command":"echo root v2"}` {
		t.Fatalf("second snapshot nodes = %+v", cfg2.Nodes)
	}
}

// TestReviewSameKeyConcurrentWaitersRecheckAfterTaskLock proves that two
// same-key Root creations that both passed the initial RR consistent read
// before the first commits do not fail with Snapshot/Root duplicate conflicts:
// the waiter rechecks the idempotency key with a current read after acquiring
// task_lock.
func TestReviewSameKeyConcurrentWaitersRecheckAfterTaskLock(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	if _, err := conn.ExecContext(ctx,
		"INSERT INTO crocodile_task_lock (task_id, updated_at) VALUES ('100', 1)"); err != nil {
		t.Fatalf("insert task_lock row error = %v", err)
	}

	lockConn := mustConn(t)
	defer lockConn.Close()
	lockTx, err := lockConn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatalf("lock BeginTx error = %v", err)
	}
	if _, err := lockTx.ExecContext(ctx,
		"SELECT task_id FROM crocodile_task_lock WHERE task_id = '100' FOR UPDATE"); err != nil {
		t.Fatalf("lock task row error = %v", err)
	}

	key := manualRootKey(t, "100", "req-same-waiters")
	const workers = 4
	type outcome struct {
		root    *RootExecution
		created bool
		err     error
	}
	outcomes := make(chan outcome, workers)
	for i := 0; i < workers; i++ {
		go func() {
			root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
			outcomes <- outcome{root: root, created: created, err: err}
		}()
	}
	// All workers built their snapshot and are blocked before task_lock.
	waitForLockWaitCount(t, conn, workers)

	if err := lockTx.Rollback(); err != nil {
		t.Fatalf("release task lock error = %v", err)
	}

	createdCount := 0
	rootIDs := make(map[string]int)
	for i := 0; i < workers; i++ {
		out := <-outcomes
		if out.err != nil {
			t.Fatalf("concurrent same-key error = %v", out.err)
		}
		if out.created {
			createdCount++
		}
		rootIDs[out.root.RootExecutionID]++
	}
	if createdCount != 1 || len(rootIDs) != 1 {
		t.Fatalf("createdCount=%d distinctRootIDs=%d, want 1/1", createdCount, len(rootIDs))
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 1 {
		t.Fatalf("root count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 1 {
		t.Fatalf("snapshot count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 3 {
		t.Fatalf("node count = %d, want 3", got)
	}
}

// TestReviewConcurrentSameKeyWithPreexistingTaskLock exercises the steady state
// where crocodile_task_lock already exists (so waiters block on the row lock
// instead of racing on the first INSERT).
func TestReviewConcurrentSameKeyWithPreexistingTaskLock(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	if _, err := conn.ExecContext(ctx,
		"INSERT INTO crocodile_task_lock (task_id, updated_at) VALUES ('100', 1)"); err != nil {
		t.Fatalf("insert task_lock row error = %v", err)
	}
	key := manualRootKey(t, "100", "req-same-preexisting-lock")

	const workers = 8
	start := make(chan struct{})
	type outcome struct {
		root    *RootExecution
		created bool
		err     error
	}
	outcomes := make(chan outcome, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
			outcomes <- outcome{root: root, created: created, err: err}
		}()
	}
	close(start)
	wg.Wait()
	close(outcomes)

	createdCount := 0
	rootIDs := make(map[string]int)
	for out := range outcomes {
		if out.err != nil {
			t.Fatalf("concurrent same-key error = %v", out.err)
		}
		if out.created {
			createdCount++
		}
		rootIDs[out.root.RootExecutionID]++
	}
	if createdCount != 1 || len(rootIDs) != 1 {
		t.Fatalf("createdCount=%d distinctRootIDs=%d, want 1/1", createdCount, len(rootIDs))
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 1 {
		t.Fatalf("root count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 1 {
		t.Fatalf("snapshot count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 3 {
		t.Fatalf("node count = %d, want 3", got)
	}
}

// TestReviewRootReplayFailsClosedOnPersistedIntegrityViolations verifies that
// an existing idempotent Root is only reused after verifying RootExecutionID,
// stored digest/version and the referenced Snapshot in full.
func TestReviewRootReplayFailsClosedOnPersistedIntegrityViolations(t *testing.T) {
	t.Run("root_id_mismatch", func(t *testing.T) {
		setupBatch2DB(t)
		ctx := context.Background()
		conn := mustConn(t)
		defer conn.Close()
		setupBatch2Tree(t, conn)
		key := manualRootKey(t, "100", "req-corrupt-root-id")
		root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if err != nil || !created {
			t.Fatalf("create root: created=%v err=%v", created, err)
		}
		fakeRootID := "R-" + fmt.Sprintf("%040d", 0)
		// sql_mode does not enforce this column's format at DB level; directly
		// corrupt the persisted primary key to simulate tampering.
		if _, err := conn.ExecContext(ctx,
			"UPDATE crocodile_task_execution SET root_execution_id = ? WHERE root_execution_id = ?",
			fakeRootID, root.RootExecutionID); err != nil {
			t.Fatalf("corrupt root id error = %v", err)
		}
		_, _, replayErr := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if !errors.Is(replayErr, ErrRootExecutionIDConflict) {
			t.Fatalf("replay error = %v, want ErrRootExecutionIDConflict", replayErr)
		}
	})

	t.Run("snapshot_missing", func(t *testing.T) {
		setupBatch2DB(t)
		ctx := context.Background()
		conn := mustConn(t)
		defer conn.Close()
		setupBatch2Tree(t, conn)
		key := manualRootKey(t, "100", "req-corrupt-snapshot-missing")
		root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if err != nil || !created {
			t.Fatalf("create root: created=%v err=%v", created, err)
		}
		if _, err := conn.ExecContext(ctx,
			"DELETE FROM crocodile_execution_snapshot WHERE root_execution_id = ?",
			root.RootExecutionID); err != nil {
			t.Fatalf("delete snapshot error = %v", err)
		}
		_, _, replayErr := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if !errors.Is(replayErr, ErrSnapshotIncomplete) {
			t.Fatalf("replay error = %v, want ErrSnapshotIncomplete", replayErr)
		}
	})

	t.Run("snapshot_id_mismatch", func(t *testing.T) {
		setupBatch2DB(t)
		ctx := context.Background()
		conn := mustConn(t)
		defer conn.Close()
		setupBatch2Tree(t, conn)
		key := manualRootKey(t, "100", "req-corrupt-snapshot-id")
		root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if err != nil || !created {
			t.Fatalf("create root: created=%v err=%v", created, err)
		}
		if _, err := conn.ExecContext(ctx,
			"UPDATE crocodile_task_execution SET snapshot_id = '00000000-0000-4000-8000-000000000000' WHERE root_execution_id = ?",
			root.RootExecutionID); err != nil {
			t.Fatalf("corrupt snapshot id error = %v", err)
		}
		_, _, replayErr := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if !errors.Is(replayErr, ErrSnapshotIncomplete) {
			t.Fatalf("replay error = %v, want ErrSnapshotIncomplete", replayErr)
		}
	})

	t.Run("snapshot_version_mismatch", func(t *testing.T) {
		setupBatch2DB(t)
		ctx := context.Background()
		conn := mustConn(t)
		defer conn.Close()
		setupBatch2Tree(t, conn)
		key := manualRootKey(t, "100", "req-corrupt-snapshot-version")
		root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if err != nil || !created {
			t.Fatalf("create root: created=%v err=%v", created, err)
		}
		if _, err := conn.ExecContext(ctx,
			"UPDATE crocodile_task_execution SET task_version = task_version + 1 WHERE root_execution_id = ?",
			root.RootExecutionID); err != nil {
			t.Fatalf("corrupt root version error = %v", err)
		}
		_, _, replayErr := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
		if !errors.Is(replayErr, ErrSnapshotIncomplete) {
			t.Fatalf("replay error = %v, want ErrSnapshotIncomplete", replayErr)
		}
	})
}

// TestReviewRootCreateCommitResponseLostReconciles simulates MySQL applying
// COMMIT while the client receives a connection error. The call must reconcile
// on the primary, return the committed Root as success, and never duplicate
// Snapshot/Node rows.
func TestReviewRootCreateCommitResponseLostReconciles(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	reinitCurrentBatch2DB(t, "mysql-commit-fault", 6)

	var hookCalls int32
	commitFaultHook.Store(commitFaultFunc(func(tx driver.Tx) error {
		if atomic.AddInt32(&hookCalls, 1) == 1 {
			if err := tx.Commit(); err != nil {
				return err
			}
			return errors.New("simulated connection loss after COMMIT was applied")
		}
		return tx.Commit()
	}))
	t.Cleanup(func() { commitFaultHook.Store(commitFaultFunc(nil)) })

	creator := NewRootCreator()
	key := manualRootKey(t, "100", "req-commit-response-lost")
	root, created, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot() error = %v", err)
	}
	if root == nil {
		t.Fatal("root = nil")
	}
	if !created {
		t.Fatal("created = false, want true (matching SnapshotID proves this transaction committed)")
	}
	wantRootID := ComputeRootExecutionIDFromFrame(key.IdempotencyKey)
	if root.RootExecutionID != wantRootID || root.TaskVersion != 3 || root.Status != RootPending ||
		root.RequestID != "req-commit-response-lost" {
		t.Fatalf("reconciled root = %+v", root)
	}

	// Replaying the same idempotent request returns the same Root and does not
	// create duplicate Snapshot/Node rows.
	replay, created2, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if err != nil {
		t.Fatalf("replay error = %v", err)
	}
	if created2 || replay.RootExecutionID != root.RootExecutionID || replay.SnapshotID != root.SnapshotID {
		t.Fatalf("replay = %+v created=%v", replay, created2)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 1 {
		t.Fatalf("root count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 1 {
		t.Fatalf("snapshot count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 3 {
		t.Fatalf("node count = %d, want 3", got)
	}
}

// TestReviewRootCreateCommitNotAppliedAllowsSafeRetry simulates a COMMIT
// failure where MySQL rolled back. The call must fail closed (zero rows), and a
// retry of the same idempotent request must then create exactly one Root.
func TestReviewRootCreateCommitNotAppliedAllowsSafeRetry(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	reinitCurrentBatch2DB(t, "mysql-commit-fault", 6)

	var hookCalls int32
	commitFaultHook.Store(commitFaultFunc(func(tx driver.Tx) error {
		if atomic.AddInt32(&hookCalls, 1) == 1 {
			_ = tx.Rollback()
			return errors.New("simulated connection loss before COMMIT was applied")
		}
		return tx.Commit()
	}))
	t.Cleanup(func() { commitFaultHook.Store(commitFaultFunc(nil)) })

	creator := NewRootCreator()
	key := manualRootKey(t, "100", "req-commit-not-applied")
	_, _, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if !errors.Is(err, ErrExecutionStoreUnavailable) || !errors.Is(err, errTxCommitOutcomeUnknown) {
		t.Fatalf("error = %v, want ErrExecutionStoreUnavailable + commit outcome unknown", err)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 0 {
		t.Fatalf("root count after failed commit = %d, want 0", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 0 {
		t.Fatalf("snapshot count after failed commit = %d, want 0", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 0 {
		t.Fatalf("node count after failed commit = %d, want 0", got)
	}

	// Retry the same idempotent request with a healthy commit path.
	root, created, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if err != nil {
		t.Fatalf("retry error = %v", err)
	}
	if !created || root.RootExecutionID != ComputeRootExecutionIDFromFrame(key.IdempotencyKey) {
		t.Fatalf("retry root = %+v created=%v", root, created)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 1 {
		t.Fatalf("root count after retry = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 1 {
		t.Fatalf("snapshot count after retry = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 3 {
		t.Fatalf("node count after retry = %d, want 3", got)
	}
}

// TestReviewRootCreateRejectsPADCharToFullLengthSQLMode verifies the design
// 7.2.5 requirement that PAD_CHAR_TO_FULL_LENGTH is detected and rejected as a
// configuration error (fail-closed, zero writes) instead of silently reading a
// padded CHAR(20) TaskID.
func TestReviewRootCreateRejectsPADCharToFullLengthSQLMode(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)

	// Pin the pool to a single session so SET SESSION persists for the call.
	reinitCurrentBatch2DB(t, "mysql", 1)
	sessionConn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := sessionConn.ExecContext(ctx,
		"SET SESSION sql_mode = CONCAT(@@session.sql_mode, ',PAD_CHAR_TO_FULL_LENGTH')"); err != nil {
		_ = sessionConn.Close()
		t.Fatalf("enable PAD_CHAR_TO_FULL_LENGTH error = %v", err)
	}
	var mode string
	if err := sessionConn.QueryRowContext(ctx, "SELECT @@session.sql_mode").Scan(&mode); err != nil {
		_ = sessionConn.Close()
		t.Fatalf("read sql_mode error = %v", err)
	}
	if !containsSQLModeToken(mode, "PAD_CHAR_TO_FULL_LENGTH") {
		_ = sessionConn.Close()
		t.Fatalf("sql_mode %q does not contain PAD_CHAR_TO_FULL_LENGTH", mode)
	}
	_ = sessionConn.Close()

	key := manualRootKey(t, "100", "req-pad-mode")
	_, _, err = NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicySkip)
	if !errors.Is(err, ErrUnsupportedSQLMode) {
		t.Fatalf("error = %v, want ErrUnsupportedSQLMode", err)
	}

	c, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() second error = %v", err)
	}
	defer c.Close()
	if got := countRows(t, c, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 0 {
		t.Fatalf("root count = %d, want 0", got)
	}
	if got := countRows(t, c, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 0 {
		t.Fatalf("snapshot count = %d, want 0", got)
	}
	if got := countRows(t, c, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 0 {
		t.Fatalf("node count = %d, want 0", got)
	}
}

func containsSQLModeToken(mode, token string) bool {
	for _, part := range strings.Split(mode, ",") {
		if strings.TrimSpace(part) == token {
			return true
		}
	}
	return false
}

// TestReviewNodePathOrderingStabilityAcrossRoots verifies that NodePath uses
// the root's parentTaskIds/childTaskIds list order with 0-based indexes,
// includes parent..., master, child..., is deterministic for the same tree and
// remains stable in previously created Snapshot/Root rows.
func TestReviewNodePathOrderingStabilityAcrossRoots(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	insertTaskRow(t, conn, "91", "parent-2", `{"command":"echo p2"}`, "", "", 1)
	insertTaskRow(t, conn, "201", "child-2", `{"command":"echo c2"}`, "", "", 1)
	if _, err := conn.ExecContext(ctx,
		`UPDATE crocodile_task SET parentTaskIds = '91,90', childTaskIds = '200,201'
		 WHERE id = '100'`); err != nil {
		t.Fatalf("update root tree order error = %v", err)
	}

	creator := NewRootCreator()
	rootA, createdA, err := creator.CreateRootWithSnapshot(ctx,
		manualRootKey(t, "100", "req-paths-a"), PolicyAllow)
	if err != nil || !createdA {
		t.Fatalf("create root A: created=%v err=%v", createdA, err)
	}
	wantPaths := []string{"parent/0/91", "parent/1/90", "master/100", "child/0/200", "child/1/201"}
	nodeRepo := NewMySQLNodeExecutionRepo()
	nodesA, err := nodeRepo.ListByRoot(ctx, rootA.RootExecutionID)
	if err != nil {
		t.Fatalf("ListByRoot(A) error = %v", err)
	}
	if len(nodesA) != len(wantPaths) {
		t.Fatalf("root A node count = %d, want %d", len(nodesA), len(wantPaths))
	}
	gotPathsA := make(map[string]bool, len(nodesA))
	for _, n := range nodesA {
		gotPathsA[n.NodePath] = true
	}
	for _, p := range wantPaths {
		if !gotPathsA[p] {
			t.Fatalf("root A missing node_path %q; got %v", p, gotPathsA)
		}
	}

	// Rebuild the same task tree into another Root with PolicyAllow.
	rootB, createdB, err := creator.CreateRootWithSnapshot(ctx,
		manualRootKey(t, "100", "req-paths-b"), PolicyAllow)
	if err != nil || !createdB {
		t.Fatalf("create root B: created=%v err=%v", createdB, err)
	}
	nodesB, err := nodeRepo.ListByRoot(ctx, rootB.RootExecutionID)
	if err != nil {
		t.Fatalf("ListByRoot(B) error = %v", err)
	}
	if len(nodesB) != len(wantPaths) {
		t.Fatalf("root B node count = %d, want %d", len(nodesB), len(wantPaths))
	}
	gotPathsB := make(map[string]bool, len(nodesB))
	for _, n := range nodesB {
		gotPathsB[n.NodePath] = true
		if gotPathsA[n.NodePath] {
			// Node IDs differ by RootExecutionID even for the same path.
			for _, a := range nodesA {
				if a.NodePath == n.NodePath && a.NodeExecutionID == n.NodeExecutionID {
					t.Fatalf("node id %s reused across roots", n.NodeExecutionID)
				}
			}
		}
	}
	for _, p := range wantPaths {
		if !gotPathsB[p] {
			t.Fatalf("root B missing node_path %q; got %v", p, gotPathsB)
		}
	}

	// Old Snapshot paths remain unchanged (snapshot rows are immutable).
	snapRepo := NewMySQLExecutionSnapshotRepo()
	snapA, err := snapRepo.GetByRootID(ctx, rootA.RootExecutionID)
	if err != nil {
		t.Fatalf("GetByRootID(A) error = %v", err)
	}
	cfgA, err := snapA.DecodeSnapshotConfig()
	if err != nil {
		t.Fatalf("DecodeSnapshotConfig(A) error = %v", err)
	}
	if len(cfgA.Nodes) != len(wantPaths) {
		t.Fatalf("snapshot A node count = %d, want %d", len(cfgA.Nodes), len(wantPaths))
	}
	for i, p := range wantPaths {
		if cfgA.Nodes[i].NodePath != p {
			t.Fatalf("snapshot A node[%d].path = %q, want %q", i, cfgA.Nodes[i].NodePath, p)
		}
	}
}

// TestReviewRetryCompensateIdentityValidatedButRootCreationUnsupported
// documents the current batch boundary: identity/digest/raw validation accepts
// retry and compensate requests, while CreateRootWithSnapshot intentionally
// rejects Root creation with ErrRootCreationUnsupported (phase P5) and writes
// no rows.
func TestReviewRetryCompensateIdentityValidatedButRootCreationUnsupported(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)

	cases := []struct {
		name    string
		trigger TriggerType
		body    string
		request string
	}{
		{
			name:    "retry",
			trigger: TriggerRetry,
			body:    `{"task_id":"100","request_id":"req-retry-identity","retry_of_root_execution_id":"R-abc"}`,
			request: "req-retry-identity",
		},
		{
			name:    "compensate",
			trigger: TriggerCompensate,
			body:    `{"task_id":"100","request_id":"req-comp-identity","compensate_of_root_execution_id":"R-abc","compensate_params":{"k":"v"}}`,
			request: "req-comp-identity",
		},
	}
	creator := NewRootCreator()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := ParseAPIRequestRaw([]byte(tc.body), tc.trigger)
			if err != nil {
				t.Fatalf("ParseAPIRequestRaw() error = %v", err)
			}
			key, err := BuildAPIRequestKey(req)
			if err != nil {
				t.Fatalf("BuildAPIRequestKey() error = %v", err)
			}
			wantRootID := ComputeRootExecutionIDFromFrame(key.IdempotencyKey)
			if key.TaskID != "100" || key.RequestID != tc.request || len(key.IdempotencyKey) == 0 {
				t.Fatalf("validated key = %+v", key)
			}
			if wantRootID == "" {
				t.Fatal("empty derived root id")
			}
			_, _, createErr := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
			// P5：retry/compensate Root 创建已支持；这里引用不存在的源 Root，
			// 必须因目标不合法被拒绝且不落库。
			wantErr := ErrRetryTargetNotEligible
			if tc.trigger == TriggerCompensate {
				wantErr = ErrCompensateTargetNotEligible
			}
			if !errors.Is(createErr, wantErr) {
				t.Fatalf("CreateRootWithSnapshot() error = %v, want %v", createErr, wantErr)
			}
			if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 0 {
				t.Fatalf("root count = %d, want 0", got)
			}
			if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 0 {
				t.Fatalf("snapshot count = %d, want 0", got)
			}
			if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 0 {
				t.Fatalf("node count = %d, want 0", got)
			}
		})
	}
}

// TestReviewRawJSONExplicitReplacementRuneIsValid verifies explicit U+FFFD is
// accepted as a valid Unicode scalar (it is only invalid when produced by
// replacing malformed bytes, which the parser rejects).
func TestReviewRawJSONExplicitReplacementRuneIsValid(t *testing.T) {
	body := []byte(`{"task_id":"100","request_id":"req-\ufffd","compensate_of_root_execution_id":"R-abc","compensate_params":{"s":"\ufffd"}}`)
	req, err := ParseAPIRequestRaw(body, TriggerCompensate)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw() error = %v", err)
	}
	if req.RequestID != "req-\ufffd" {
		t.Fatalf("RequestID = %q", req.RequestID)
	}
	if _, err := BuildAPIRequestKey(req); err != nil {
		t.Fatalf("BuildAPIRequestKey() error = %v", err)
	}

	invalid := []byte("{\"task_id\":\"100\",\"request_id\":\"r1\",\"compensate_of_root_execution_id\":\"R-abc\",\"compensate_params\":{\"s\":\"\xff\"}}")
	if _, err := ParseAPIRequestRaw(invalid, TriggerCompensate); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("invalid UTF-8 error = %v, want ErrInvalidRequestParam", err)
	}
}
