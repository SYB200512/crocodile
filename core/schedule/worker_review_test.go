package schedule

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/tasktype"
)

func openReviewRawDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	raw, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open(raw) error = %v", err)
	}
	if err := raw.PingContext(context.Background()); err != nil {
		_ = raw.Close()
		t.Fatalf("raw.Ping() error = %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	return raw
}

func reviewAdminDB(t *testing.T, baseDSN string) (*sql.DB, *mysql.Config) {
	t.Helper()
	cfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("mysql.ParseDSN(%s) error = %v", baseDSN, err)
	}
	adminCfg := *cfg
	adminCfg.DBName = ""
	admin, err := sql.Open("mysql", adminCfg.FormatDSN())
	if err != nil {
		t.Fatalf("open admin db error = %v", err)
	}
	if err := admin.PingContext(context.Background()); err != nil {
		_ = admin.Close()
		t.Fatalf("admin ping error = %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	return admin, cfg
}

func reviewClientConfig(workerID, dsn, spoolDir string) string {
	return fmt.Sprintf(`
[client]
port = 8091
workerid = %q
leasettl = "15s"
resultspooldir = %q

[client.db]
drivename = "mysql"
dsn = %q
maxidle = 2
maxconn = 8
maxquerytime = "5s"
`, workerID, spoolDir, dsn)
}

func reviewWaitNodeStatus(t *testing.T, raw *sql.DB, nodeID string, want execution.NodeStatus, timeout time.Duration) *execution.NodeExecution {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last *execution.NodeExecution
	var lastErr error
	for time.Now().Before(deadline) {
		repo := execution.NewMySQLNodeExecutionRepo()
		node, err := repo.Get(context.Background(), nodeID)
		if err == nil {
			last = node
			if node.Status == want {
				return node
			}
		} else {
			lastErr = err
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("node %s did not reach status %s within %s; last=%+v err=%v", nodeID, want, timeout, last, lastErr)
	return nil
}

func TestWorkerStartupReadOnlyPrimaryNotReady(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	baseCfgForSchema, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("ParseDSN() error = %v", err)
	}
	admin, baseCfg := reviewAdminDB(t, dsn)
	ctx := context.Background()

	var originalReadOnly int
	if err := admin.QueryRowContext(ctx, "SELECT @@global.read_only").Scan(&originalReadOnly); err != nil {
		t.Fatalf("query global read_only error = %v", err)
	}
	if originalReadOnly != 0 {
		t.Skipf("global read_only already %d; cannot run read-only primary assertion", originalReadOnly)
	}
	if _, err := admin.ExecContext(ctx, "SET GLOBAL read_only = 1"); err != nil {
		t.Fatalf("SET GLOBAL read_only=1 error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.ExecContext(context.Background(), "SET GLOBAL read_only = 0")
	})
	// Confirm the server actually reports read_only=1 on a fresh connection.
	freshCfg := *baseCfg
	freshDB, err := sql.Open("mysql", freshCfg.FormatDSN())
	if err != nil {
		t.Fatalf("open fresh read-only conn error = %v", err)
	}
	var seenReadOnly int
	if err := freshDB.QueryRowContext(ctx, "SELECT @@read_only").Scan(&seenReadOnly); err != nil {
		_ = freshDB.Close()
		t.Fatalf("fresh read_only query error = %v", err)
	}
	_ = freshDB.Close()
	if seenReadOnly != 1 {
		t.Fatalf("@@read_only after SET GLOBAL = %d, want 1", seenReadOnly)
	}

	raw := openReviewRawDB(t, dsn)
	var beforeProbeValue int64
	if err := raw.QueryRowContext(ctx,
		"SELECT probe_value FROM crocodile_internal_probe WHERE probe_id = ?", "worker_primary_write").
		Scan(&beforeProbeValue); err != nil {
		t.Fatalf("query probe value error = %v", err)
	}

	spoolDir := filepath.Join(t.TempDir(), "results")
	loadCoreConfForTest(t, reviewClientConfig("readonly-worker", dsn, spoolDir))
	withWorkerGlobalsReset(t)
	InitWorker()
	rt := getWorkerRuntime()
	if rt == nil {
		t.Fatal("InitWorker did not set runtime")
	}
	workerID, _, _, _, store, ready := rt.snapshot()
	if workerID != "readonly-worker" || store == nil {
		t.Fatalf("runtime after read-only InitWorker: id=%s storeNil=%v", workerID, store == nil)
	}
	if ready {
		t.Fatal("worker became ready against a read_only=1 primary; want fail-closed not ready")
	}
	if err := execution.CheckWritablePrimary(ctx); err == nil || !errors.Is(err, execution.ErrNotWritablePrimary) {
		t.Fatalf("CheckWritablePrimary(read_only=1) = %v, want ErrNotWritablePrimary", err)
	}
	var afterProbeValue int64
	if err := raw.QueryRowContext(ctx,
		"SELECT probe_value FROM crocodile_internal_probe WHERE probe_id = ?", "worker_primary_write").
		Scan(&afterProbeValue); err != nil {
		t.Fatalf("query probe value after error = %v", err)
	}
	if afterProbeValue != beforeProbeValue {
		t.Fatalf("probe value mutated on read-only primary: before=%d after=%d", beforeProbeValue, afterProbeValue)
	}
	_ = baseCfgForSchema
}

func TestWorkerStartupReadOnlyZeroWriteFailureNotReady(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	admin, baseCfg := reviewAdminDB(t, dsn)
	ctx := context.Background()
	schema := baseCfg.DBName
	if schema == "" {
		t.Fatal("isolated test DB name is empty")
	}
	const roUser = "croc_worker_probe_ro"
	const roPass = "croc_worker_probe_ro_pw"
	if _, err := admin.ExecContext(ctx, "DROP USER IF EXISTS '"+roUser+"'@'%'"); err != nil {
		t.Fatalf("drop old restricted user error = %v", err)
	}
	if _, err := admin.ExecContext(ctx, "CREATE USER '"+roUser+"'@'%' IDENTIFIED BY '"+roPass+"'"); err != nil {
		t.Fatalf("create restricted user error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = admin.ExecContext(context.Background(), "DROP USER IF EXISTS '"+roUser+"'@'%'")
	})
	if _, err := admin.ExecContext(ctx, "GRANT SELECT ON `"+schema+"`.* TO '"+roUser+"'@'%'"); err != nil {
		t.Fatalf("grant restricted user error = %v", err)
	}
	roCfg := *baseCfg
	roCfg.User = roUser
	roCfg.Passwd = roPass
	roDSN := roCfg.FormatDSN()

	roRaw := openReviewRawDB(t, roDSN)
	var readOnly, superReadOnly int
	if err := roRaw.QueryRowContext(ctx, "SELECT @@read_only, @@super_read_only").Scan(&readOnly, &superReadOnly); err != nil {
		t.Fatalf("restricted read_only query error = %v", err)
	}
	if readOnly != 0 {
		t.Fatalf("test precondition failed: restricted connection @@read_only=%d, want 0", readOnly)
	}

	baseRaw := openReviewRawDB(t, dsn)
	var beforeProbeValue, beforeUpdated int64
	if err := baseRaw.QueryRowContext(ctx,
		"SELECT probe_value, updated_at FROM crocodile_internal_probe WHERE probe_id = ?", "worker_primary_write").
		Scan(&beforeProbeValue, &beforeUpdated); err != nil {
		t.Fatalf("query probe row error = %v", err)
	}

	spoolDir := filepath.Join(t.TempDir(), "results")
	loadCoreConfForTest(t, reviewClientConfig("probe-write-fail-worker", roDSN, spoolDir))
	withWorkerGlobalsReset(t)
	t.Cleanup(func() {
		_ = db.NewDb(
			db.Drivename("mysql"),
			db.Dsn(dsn),
			db.MaxIdleConnection(4),
			db.MaxOpenConnection(10),
		)
	})
	InitWorker()
	rt := getWorkerRuntime()
	if rt == nil {
		t.Fatal("InitWorker did not set runtime")
	}
	workerID, _, _, _, store, ready := rt.snapshot()
	if workerID != "probe-write-fail-worker" || store == nil {
		t.Fatalf("runtime after probe-failure InitWorker: id=%s storeNil=%v", workerID, store == nil)
	}
	if ready {
		t.Fatal("worker became ready when @@read_only=0 but actual UPDATE probe failed; want fail-closed not ready")
	}
	if err := execution.CheckWritablePrimary(ctx); err == nil || !errors.Is(err, execution.ErrExecutionStoreUnavailable) {
		t.Fatalf("CheckWritablePrimary(read_only=0, UPDATE denied) = %v, want ErrExecutionStoreUnavailable", err)
	}
	var afterProbeValue, afterUpdated int64
	if err := baseRaw.QueryRowContext(ctx,
		"SELECT probe_value, updated_at FROM crocodile_internal_probe WHERE probe_id = ?", "worker_primary_write").
		Scan(&afterProbeValue, &afterUpdated); err != nil {
		t.Fatalf("query probe row after error = %v", err)
	}
	if afterProbeValue != beforeProbeValue || afterUpdated != beforeUpdated {
		t.Fatalf("probe row mutated by failed probe: before=(%d,%d) after=(%d,%d)",
			beforeProbeValue, beforeUpdated, afterProbeValue, afterUpdated)
	}
}

func TestWorkerStartupWritablePrimaryReadyProbeRollback(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	raw := openReviewRawDB(t, dsn)
	ctx := context.Background()
	var beforeValue, beforeUpdated int64
	if err := raw.QueryRowContext(ctx,
		"SELECT probe_value, updated_at FROM crocodile_internal_probe WHERE probe_id = ?", "worker_primary_write").
		Scan(&beforeValue, &beforeUpdated); err != nil {
		t.Fatalf("query probe row error = %v", err)
	}
	spoolDir := filepath.Join(t.TempDir(), "results")
	loadCoreConfForTest(t, reviewClientConfig("writable-worker", dsn, spoolDir))
	withWorkerGlobalsReset(t)
	InitWorker()
	rt := getWorkerRuntime()
	if rt == nil {
		t.Fatal("InitWorker did not set runtime")
	}
	workerID, runID, ttl, _, store, ready := rt.snapshot()
	if workerID != "writable-worker" || runID == "" || ttl != 15*time.Second || store == nil || !ready {
		t.Fatalf("runtime after writable InitWorker: id=%s run=%s ttl=%s storeNil=%v ready=%v",
			workerID, runID, ttl, store == nil, ready)
	}
	if got := rt.getResultSpool(); got == nil || got.dir != spoolDir {
		t.Fatalf("runtime result spool = %+v, want dir %s", got, spoolDir)
	}
	var afterValue, afterUpdated int64
	if err := raw.QueryRowContext(ctx,
		"SELECT probe_value, updated_at FROM crocodile_internal_probe WHERE probe_id = ?", "worker_primary_write").
		Scan(&afterValue, &afterUpdated); err != nil {
		t.Fatalf("query probe row after error = %v", err)
	}
	if afterValue != beforeValue || afterUpdated != beforeUpdated {
		t.Fatalf("probe rollback failed: before=(%d,%d) after=(%d,%d)",
			beforeValue, beforeUpdated, afterValue, afterUpdated)
	}
}

func TestWorkerResultSpoolSurvivesDBOutageAndRecovers(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	_, baseCfg := reviewAdminDB(t, dsn)
	ctx := context.Background()
	spoolDir := filepath.Join(t.TempDir(), "results")

	oldInterval := resultSpoolRetryInterval
	resultSpoolRetryInterval = 100 * time.Millisecond
	t.Cleanup(func() { resultSpoolRetryInterval = oldInterval })

	var runnerCalls int32
	withGetTaskRunner(t, func(*pb.TaskReq) (tasktype.TaskRuner, error) {
		return &testTaskRunner{run: func(ctx context.Context) io.ReadCloser {
			atomic.AddInt32(&runnerCalls, 1)
			// Simulate MySQL becoming unreachable while the task is executing:
			// the running task must continue and finish locally.
			badCfg := *baseCfg
			badCfg.Addr = "127.0.0.1:1"
			badCfg.Timeout = 200 * time.Millisecond
			badCfg.ReadTimeout = 200 * time.Millisecond
			badCfg.WriteTimeout = 200 * time.Millisecond
			if err := db.NewDb(
				db.Drivename("mysql"),
				db.Dsn(badCfg.FormatDSN()),
				db.MaxIdleConnection(1),
				db.MaxOpenConnection(2),
			); err != nil {
				t.Logf("db.NewDb(bad) during execution returned %v", err)
			}
			return io.NopCloser(strings.NewReader("ledgerless-ok\n    0"))
		}}, nil
	})
	loadCoreConfForTest(t, reviewClientConfig("outage-worker", dsn, spoolDir))
	withWorkerGlobalsReset(t)
	InitWorker()
	rt := getWorkerRuntime()
	if rt == nil {
		t.Fatal("InitWorker did not set runtime")
	}
	workerID, workerRunID, _, _, _, ready := rt.snapshot()
	if workerID != "outage-worker" || !ready {
		t.Fatalf("runtime after InitWorker: id=%s ready=%v", workerID, ready)
	}

	activateWorkerTestFence(t, 7)
	root, node := createWorkerTestDispatchedNode(t, "req-review-outage", 7)

	stream := runTaskOnce(t, workerTaskReq(root, node, 7))
	final := stream.last()
	if final.GetPhase() != taskPhaseFinished || final.GetStatus() != string(execution.NodeSucceeded) ||
		final.GetExitCode() != 0 || final.GetMessage() != "finish_confirmation_failed" {
		t.Fatalf("task during DB outage final = %+v, want finished/Succeeded/0/finish_confirmation_failed", final)
	}
	if got := atomic.LoadInt32(&runnerCalls); got != 1 {
		t.Fatalf("runner calls during DB outage = %d, want 1 (task must continue executing)", got)
	}

	spool := rt.getResultSpool()
	records, diags := spool.loadAll()
	if len(diags) != 0 {
		t.Fatalf("spool diagnostics = %v, want none", diags)
	}
	if len(records) != 1 {
		t.Fatalf("spooled records = %d, want 1", len(records))
	}
	rec := records[0]
	if rec.NodeExecutionID != node.NodeExecutionID || rec.WorkerID != workerID ||
		rec.WorkerRunID != workerRunID || rec.ExecutionToken != 7 ||
		rec.Status != string(execution.NodeSucceeded) || rec.ResultCode != 0 ||
		rec.ResultSummary != "ledgerless-ok\n    0" || rec.DeadLettered ||
		rec.Attempts != 1 || rec.LastRetryError == "" || rec.NextRetryAt == 0 {
		t.Fatalf("spooled record after DB outage = %+v", rec)
	}

	raw := openReviewRawDB(t, dsn)
	var status string
	if err := raw.QueryRowContext(ctx,
		"SELECT status FROM crocodile_node_execution WHERE node_execution_id = ?", node.NodeExecutionID).
		Scan(&status); err != nil {
		t.Fatalf("query ledger during outage error = %v", err)
	}
	if status != string(execution.NodeRunning) {
		t.Fatalf("ledger status during DB outage = %s, want Running", status)
	}

	// Restore MySQL; the background retry loop must write back the staged result.
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(dsn),
		db.MaxIdleConnection(4),
		db.MaxOpenConnection(10),
	); err != nil {
		t.Fatalf("restore db.NewDb() error = %v", err)
	}
	recovered := reviewWaitNodeStatus(t, raw, node.NodeExecutionID, execution.NodeSucceeded, 6*time.Second)
	if recovered.ResultSummary != "ledgerless-ok\n    0" || recovered.ResultCode != 0 ||
		recovered.WorkerID != workerID || recovered.WorkerRunID != workerRunID ||
		recovered.ExecutionToken != 7 {
		t.Fatalf("recovered ledger node = %+v", recovered)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		records, diags = spool.loadAll()
		if len(diags) == 0 && len(records) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("spool not cleared after confirmed write-back: records=%d diags=%v", len(records), diags)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := atomic.LoadInt32(&runnerCalls); got != 1 {
		t.Fatalf("runner calls after recovery = %d, want 1 (no re-execution)", got)
	}
}

func TestWorkerResultSpoolIdentityTerminalAndFailClosed(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	ctx := context.Background()
	activateWorkerTestFence(t, 7)
	spoolDir := filepath.Join(t.TempDir(), "results")
	repo := execution.NewMySQLNodeExecutionRepo()
	rt := &workerRuntime{
		workerID:    "spool-guard-worker",
		workerRunID: "run-old",
		leaseTTL:    15 * time.Second,
		store:       repo,
		spool:       newResultSpool(spoolDir),
		ready:       true,
	}
	withWorkerRuntime(t, rt)
	spool := rt.getResultSpool()
	raw := openReviewRawDB(t, dsn)

	newSpoolRecord := func(root *execution.RootExecution, node execution.NodeExecution, token uint64, runID string,
		status execution.NodeStatus, code int, summary string) *spooledNodeResult {
		now := time.Now().UnixMilli()
		return &spooledNodeResult{
			NodeExecutionID: node.NodeExecutionID,
			RootExecutionID: root.RootExecutionID,
			WorkerID:        "spool-guard-worker",
			WorkerRunID:     runID,
			ExecutionToken:  token,
			Status:          string(status),
			ResultCode:      code,
			ResultSummary:   summary,
			CreatedAt:       now,
			UpdatedAt:       now,
		}
	}

	// 1) Successful recovery + idempotent duplicate + conflicting terminal rejection.
	root1, node1 := createWorkerTestDispatchedNode(t, "req-review-spool-1", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(root1, node1, 7, "spool-guard-worker", "run-old")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(node1) = (%+v, %v)", d, err)
	}
	rec1 := newSpoolRecord(root1, node1, 7, "run-old", execution.NodeSucceeded, 0, "first-result")
	unlock := spool.lock(rec1.lockKey())
	if err := spool.Save(rec1); err != nil {
		unlock()
		t.Fatalf("spool.Save(rec1) error = %v", err)
	}
	unlock()
	replayWorkerResultSpool(ctx, rt, true)
	got1, err := repo.Get(ctx, node1.NodeExecutionID)
	if err != nil || got1.Status != execution.NodeSucceeded || got1.ResultSummary != "first-result" {
		t.Fatalf("node1 after spool write-back = (%+v, %v)", got1, err)
	}
	if records, _ := spool.loadAll(); len(records) != 0 {
		t.Fatalf("spool after confirmed write-back = %d, want 0", len(records))
	}

	dup := newSpoolRecord(root1, node1, 7, "run-old", execution.NodeSucceeded, 0, "duplicate-result")
	if err := spool.Save(dup); err != nil {
		t.Fatalf("spool.Save(dup) error = %v", err)
	}
	replayWorkerResultSpool(ctx, rt, true)
	got1, _ = repo.Get(ctx, node1.NodeExecutionID)
	if got1.Status != execution.NodeSucceeded || got1.ResultSummary != "first-result" {
		t.Fatalf("duplicate write-back mutated terminal node1: %+v", got1)
	}
	if records, _ := spool.loadAll(); len(records) != 0 {
		t.Fatalf("duplicate spool record not cleared: %d", len(records))
	}

	conflict := newSpoolRecord(root1, node1, 7, "run-old", execution.NodeFailed, 1, "conflicting-result")
	if err := spool.Save(conflict); err != nil {
		t.Fatalf("spool.Save(conflict) error = %v", err)
	}
	replayWorkerResultSpool(ctx, rt, true)
	got1, _ = repo.Get(ctx, node1.NodeExecutionID)
	if got1.Status != execution.NodeSucceeded || got1.ResultSummary != "first-result" {
		t.Fatalf("conflicting terminal write-back mutated node1: %+v", got1)
	}
	records, diags := spool.loadAll()
	if len(diags) != 0 || len(records) != 1 {
		t.Fatalf("conflict spool state = records %d diags %v, want 1 dead-lettered record", len(records), diags)
	}
	if !records[0].DeadLettered || records[0].DeadLetterReason == "" || records[0].LastRetryError == "" {
		t.Fatalf("conflict record not dead-lettered with diagnostics: %+v", records[0])
	}
	// Dead-lettered record stays fail-closed and is not retried/overwritten.
	replayWorkerResultSpool(ctx, rt, true)
	got1, _ = repo.Get(ctx, node1.NodeExecutionID)
	if got1.Status != execution.NodeSucceeded || got1.ResultSummary != "first-result" {
		t.Fatalf("dead-letter replay mutated node1: %+v", got1)
	}
	// Clean up the intentionally dead-lettered file.
	_ = os.Remove(filepath.Join(spoolDir, records[0].lockKey()+resultSpoolFileExt))

	// 2) Old worker/run result must not overwrite a new execution instance
	// (same worker_id/token, new worker_run_id).
	root2, node2 := createWorkerTestDispatchedNode(t, "req-review-spool-2", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(root2, node2, 7, "spool-guard-worker", "run-old")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(node2) = (%+v, %v)", d, err)
	}
	if _, err := raw.ExecContext(ctx,
		`UPDATE crocodile_node_execution
		 SET status = ?, worker_id = ?, worker_run_id = ?, execution_token = ?, lease_expire_at = ?
		 WHERE node_execution_id = ?`,
		string(execution.NodeRunning), "spool-guard-worker", "run-new", 7,
		time.Now().Add(time.Minute).UnixMilli(), node2.NodeExecutionID); err != nil {
		t.Fatalf("prepare new execution instance node2 error = %v", err)
	}
	oldRec2 := newSpoolRecord(root2, node2, 7, "run-old", execution.NodeSucceeded, 0, "old-late-result")
	if err := spool.Save(oldRec2); err != nil {
		t.Fatalf("spool.Save(oldRec2) error = %v", err)
	}
	replayWorkerResultSpool(ctx, rt, true)
	got2, _ := repo.Get(ctx, node2.NodeExecutionID)
	if got2.Status != execution.NodeRunning || got2.WorkerRunID != "run-new" ||
		got2.ResultSummary != "" {
		t.Fatalf("old worker result overwrote new execution instance: %+v", got2)
	}
	records, _ = spool.loadAll()
	if len(records) != 1 || !records[0].DeadLettered || records[0].DeadLetterReason == "" {
		t.Fatalf("old-instance spool record = %+v, want dead-lettered", records)
	}
	_ = os.Remove(filepath.Join(spoolDir, records[0].lockKey()+resultSpoolFileExt))

	// 3) Old worker with old token must not overwrite a new terminal instance.
	root3, node3 := createWorkerTestDispatchedNode(t, "req-review-spool-3", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(root3, node3, 7, "spool-guard-worker", "run-old")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(node3) = (%+v, %v)", d, err)
	}
	if _, err := raw.ExecContext(ctx,
		`UPDATE crocodile_node_execution
		 SET status = ?, worker_id = ?, worker_run_id = ?, execution_token = ?, result_summary = ?
		 WHERE node_execution_id = ?`,
		string(execution.NodeSucceeded), "new-worker", "run-new", 8, "new-instance-result",
		node3.NodeExecutionID); err != nil {
		t.Fatalf("prepare new terminal instance node3 error = %v", err)
	}
	oldRec3 := newSpoolRecord(root3, node3, 7, "run-old", execution.NodeFailed, 1, "old-late-failure")
	if err := spool.Save(oldRec3); err != nil {
		t.Fatalf("spool.Save(oldRec3) error = %v", err)
	}
	replayWorkerResultSpool(ctx, rt, true)
	got3, _ := repo.Get(ctx, node3.NodeExecutionID)
	if got3.Status != execution.NodeSucceeded || got3.WorkerID != "new-worker" ||
		got3.ExecutionToken != 8 || got3.ResultSummary != "new-instance-result" {
		t.Fatalf("old token result overwrote new terminal instance: %+v", got3)
	}
	records, _ = spool.loadAll()
	if len(records) != 1 || !records[0].DeadLettered {
		t.Fatalf("old-token spool record = %+v, want dead-lettered", records)
	}
	_ = os.Remove(filepath.Join(spoolDir, records[0].lockKey()+resultSpoolFileExt))

	// 4) Corrupt/identity-less spool files are diagnosed and kept, never applied.
	if err := os.WriteFile(filepath.Join(spoolDir, "corrupt.json"), []byte("{not-json"), 0o600); err != nil {
		t.Fatalf("write corrupt spool file error = %v", err)
	}
	if err := os.WriteFile(filepath.Join(spoolDir, "missing-identity.json"),
		[]byte(`{"node_execution_id":"only-node","status":"Succeeded"}`), 0o600); err != nil {
		t.Fatalf("write invalid spool file error = %v", err)
	}
	records, diags = spool.loadAll()
	if len(records) != 0 || len(diags) != 2 {
		t.Fatalf("invalid spool load = records %d diags %v, want 0/2", len(records), diags)
	}
	for _, path := range []string{
		filepath.Join(spoolDir, "corrupt.json"),
		filepath.Join(spoolDir, "missing-identity.json"),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("corrupt spool file %s was not kept for diagnosis: %v", path, err)
		}
	}
}

func TestWorkerRestartRecoversPendingSpooledResult(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	ctx := context.Background()
	spoolDir := filepath.Join(t.TempDir(), "results")

	var runnerCalls int32
	withGetTaskRunner(t, outputRunnerFactory(&runnerCalls, "restart-result\n    0"))
	rt1 := &workerRuntime{
		workerID:    "restart-spool-worker",
		workerRunID: "run-old",
		leaseTTL:    15 * time.Second,
		store: &hookWorkerStore{
			workerExecutionStore: execution.NewMySQLNodeExecutionRepo(),
			finishNode: func(context.Context, execution.NodeFinishRequest) (bool, error) {
				return false, errors.New("mysql temporarily unavailable")
			},
		},
		spool: newResultSpool(spoolDir),
		ready: true,
	}
	withWorkerRuntime(t, rt1)
	activateWorkerTestFence(t, 7)
	root, node := createWorkerTestDispatchedNode(t, "req-review-restart-spool", 7)
	stream := runTaskOnce(t, workerTaskReq(root, node, 7))
	if final := stream.last(); final.GetPhase() != taskPhaseFinished ||
		final.GetStatus() != string(execution.NodeSucceeded) ||
		final.GetMessage() != "finish_confirmation_failed" {
		t.Fatalf("first execution final = %+v", final)
	}
	if got := atomic.LoadInt32(&runnerCalls); got != 1 {
		t.Fatalf("runner calls before restart = %d, want 1", got)
	}
	records, diags := rt1.getResultSpool().loadAll()
	if len(diags) != 0 || len(records) != 1 || records[0].DeadLettered {
		t.Fatalf("spool before restart = records %+v diags %v", records, diags)
	}

	// Simulate Worker restart with the same worker_id and spool directory.
	loadCoreConfForTest(t, reviewClientConfig("restart-spool-worker", dsn, spoolDir))
	withWorkerGlobalsReset(t)
	InitWorker()
	rt2 := getWorkerRuntime()
	if rt2 == nil {
		t.Fatal("InitWorker did not set runtime after restart")
	}
	workerID, newRunID, _, _, _, ready := rt2.snapshot()
	if workerID != "restart-spool-worker" || newRunID == "" || newRunID == "run-old" || !ready {
		t.Fatalf("runtime after restart = id=%s run=%s ready=%v", workerID, newRunID, ready)
	}
	repo := execution.NewMySQLNodeExecutionRepo()
	recovered, err := repo.Get(ctx, node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(recovered node) error = %v", err)
	}
	if recovered.Status != execution.NodeSucceeded || recovered.ResultSummary != "restart-result\n    0" ||
		recovered.WorkerID != "restart-spool-worker" || recovered.WorkerRunID != "run-old" ||
		recovered.ExecutionToken != 7 || recovered.ResultCode != 0 {
		t.Fatalf("node after restart spool recovery = %+v", recovered)
	}
	records, diags = rt2.getResultSpool().loadAll()
	if len(diags) != 0 || len(records) != 0 {
		t.Fatalf("spool after restart recovery = records %d diags %v, want empty", len(records), diags)
	}
	if got := atomic.LoadInt32(&runnerCalls); got != 1 {
		t.Fatalf("runner calls after restart = %d, want 1 (recovered result must not re-execute task)", got)
	}
}

func TestWorkerRestartSpoolIdentityMismatchFailClosed(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	ctx := context.Background()
	spoolDir := filepath.Join(t.TempDir(), "results")
	activateWorkerTestFence(t, 7)
	repo := execution.NewMySQLNodeExecutionRepo()
	root, node := createWorkerTestDispatchedNode(t, "req-review-restart-mismatch", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(root, node, 7, "restart-mismatch-worker", "run-old")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode() = (%+v, %v)", d, err)
	}
	spool := newResultSpool(spoolDir)
	now := time.Now().UnixMilli()
	bogus := &spooledNodeResult{
		NodeExecutionID: node.NodeExecutionID,
		RootExecutionID: root.RootExecutionID,
		WorkerID:        "restart-mismatch-worker",
		WorkerRunID:     "run-old",
		ExecutionToken:  9, // wrong token for this node execution
		Status:          string(execution.NodeSucceeded),
		ResultCode:      0,
		ResultSummary:   "bogus-token-result",
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	unlock := spool.lock(bogus.lockKey())
	if err := spool.Save(bogus); err != nil {
		unlock()
		t.Fatalf("spool.Save(bogus) error = %v", err)
	}
	unlock()

	loadCoreConfForTest(t, reviewClientConfig("restart-mismatch-worker", dsn, spoolDir))
	withWorkerGlobalsReset(t)
	InitWorker()
	rt := getWorkerRuntime()
	if rt == nil || !rt.isReady() {
		t.Fatalf("runtime after restart = %+v", rt)
	}
	got, err := repo.Get(ctx, node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(node) error = %v", err)
	}
	if got.Status != execution.NodeUnknown || got.ResultSummary != "" || got.LastError != "worker_restarted_or_lost" {
		t.Fatalf("mismatched spool record mutated node = %+v, want Unknown untouched", got)
	}
	records, diags := rt.getResultSpool().loadAll()
	if len(diags) != 0 || len(records) != 1 {
		t.Fatalf("spool after mismatch restart = records %d diags %v, want 1 dead-lettered record", len(records), diags)
	}
	if !records[0].DeadLettered || records[0].DeadLetterReason == "" || records[0].LastRetryError == "" {
		t.Fatalf("mismatched spool record not dead-lettered with diagnostics: %+v", records[0])
	}
}

func TestWorkerResultSpoolRetryExhaustionDeadLettersFailClosed(t *testing.T) {
	spoolDir := filepath.Join(t.TempDir(), "results")
	spool := newResultSpool(spoolDir)
	now := time.Now().UnixMilli()
	rec := &spooledNodeResult{
		NodeExecutionID: "N-retry-exhaust",
		RootExecutionID: "R-retry-exhaust",
		WorkerID:        "retry-exhaust-worker",
		WorkerRunID:     "run-1",
		ExecutionToken:  7,
		Status:          string(execution.NodeSucceeded),
		ResultCode:      0,
		ResultSummary:   "retry-exhaust-result",
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if err := spool.Save(rec); err != nil {
		t.Fatalf("spool.Save() error = %v", err)
	}
	boErr := errors.New("mysql still unavailable")
	for i := 1; i <= resultSpoolMaxAttempts; i++ {
		spool.recordFinishFailure(rec, false, boErr, now+int64(i)*1000)
		if i < resultSpoolMaxAttempts {
			if rec.DeadLettered {
				t.Fatalf("record dead-lettered early at attempt %d", i)
			}
			wantNext := now + int64(i)*1000 + resultSpoolBackoff(i).Milliseconds()
			if rec.NextRetryAt != wantNext {
				t.Fatalf("attempt %d NextRetryAt = %d, want %d", i, rec.NextRetryAt, wantNext)
			}
			if backoff := resultSpoolBackoff(i); backoff <= 0 || backoff > resultSpoolBackoffMax {
				t.Fatalf("attempt %d backoff = %v, want within (0, %v]", i, backoff, resultSpoolBackoffMax)
			}
		}
	}
	if resultSpoolBackoff(1) != resultSpoolBackoffBase ||
		resultSpoolBackoff(2) != 2*resultSpoolBackoffBase ||
		resultSpoolBackoff(100) != resultSpoolBackoffMax {
		t.Fatalf("backoff schedule unexpected: 1=%v 2=%v 100=%v",
			resultSpoolBackoff(1), resultSpoolBackoff(2), resultSpoolBackoff(100))
	}
	if !rec.DeadLettered || rec.Attempts != resultSpoolMaxAttempts ||
		rec.DeadLetterReason != fmt.Sprintf("retry_exhausted_after_%d_attempts", resultSpoolMaxAttempts) ||
		rec.LastRetryError != boErr.Error() || rec.NextRetryAt != 0 {
		t.Fatalf("record after retry exhaustion = %+v", rec)
	}
	records, diags := spool.loadAll()
	if len(diags) != 0 || len(records) != 1 || !records[0].DeadLettered ||
		records[0].DeadLetterReason == "" || records[0].LastRetryError == "" {
		t.Fatalf("persisted spool after exhaustion = records %+v diags %v", records, diags)
	}
	// Dead-lettered record must never be written back automatically, even when
	// replay is forced (e.g. Worker restart).
	finishCalls := 0
	rt := &workerRuntime{
		workerID:    "retry-exhaust-worker",
		workerRunID: "run-restarted",
		leaseTTL:    15 * time.Second,
		store: &hookWorkerStore{
			workerExecutionStore: execution.NewMySQLNodeExecutionRepo(),
			finishNode: func(context.Context, execution.NodeFinishRequest) (bool, error) {
				finishCalls++
				return true, nil
			},
		},
		spool: spool,
		ready: true,
	}
	withWorkerRuntime(t, rt)
	replayWorkerResultSpool(context.Background(), rt, true)
	if finishCalls != 0 {
		t.Fatalf("dead-lettered record triggered %d FinishNode calls, want 0 (fail-closed)", finishCalls)
	}
	records, diags = spool.loadAll()
	if len(diags) != 0 || len(records) != 1 || !records[0].DeadLettered {
		t.Fatalf("dead-lettered spool record was removed/altered: records %+v diags %v", records, diags)
	}
}
