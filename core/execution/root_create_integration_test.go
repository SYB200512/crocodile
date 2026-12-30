package execution

import (
	"context"
	"database/sql"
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

const batch2TaskTableDDL = `CREATE TABLE crocodile_task (
	id CHAR(20) NOT NULL,
	name VARCHAR(30) NOT NULL,
	taskType INT NOT NULL DEFAULT 0,
	taskData MEDIUMTEXT,
	run BOOL NOT NULL DEFAULT true,
	parentTaskIds VARCHAR(380),
	parentRunParallel BOOL NOT NULL DEFAULT false,
	childTaskIds VARCHAR(380),
	childRunParallel BOOL NOT NULL DEFAULT false,
	createByID CHAR(20) NOT NULL DEFAULT '',
	hostGroupID CHAR(20) NOT NULL DEFAULT '',
	cronExpr VARCHAR(1000) NOT NULL DEFAULT '',
	timeout INT NOT NULL DEFAULT -1,
	alarmUserIds VARCHAR(200) NOT NULL DEFAULT '',
	routePolicy INT NOT NULL DEFAULT 0,
	expectCode INT NOT NULL DEFAULT 0,
	expectContent TEXT,
	alarmStatus INT NOT NULL DEFAULT 0,
	remark VARCHAR(100) NOT NULL DEFAULT '',
	version BIGINT NOT NULL DEFAULT 1,
	createTime INT NOT NULL DEFAULT 0,
	updateTime INT NOT NULL DEFAULT 0,
	PRIMARY KEY (id),
	KEY idx_name (name),
	KEY idx_cbi (createByID)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

const legacyTaskTableDDL = `CREATE TABLE crocodile_task (
	id CHAR(20) NOT NULL,
	name VARCHAR(30) NOT NULL,
	taskType INT NOT NULL DEFAULT 0,
	taskData MEDIUMTEXT,
	run BOOL NOT NULL DEFAULT true,
	parentTaskIds VARCHAR(380),
	parentRunParallel BOOL NOT NULL DEFAULT false,
	childTaskIds VARCHAR(380),
	childRunParallel BOOL NOT NULL DEFAULT false,
	createByID CHAR(20) NOT NULL DEFAULT '',
	hostGroupID CHAR(20) NOT NULL DEFAULT '',
	cronExpr VARCHAR(1000) NOT NULL DEFAULT '',
	timeout INT NOT NULL DEFAULT -1,
	alarmUserIds VARCHAR(200) NOT NULL DEFAULT '',
	routePolicy INT NOT NULL DEFAULT 0,
	expectCode INT NOT NULL DEFAULT 0,
	expectContent TEXT,
	alarmStatus INT NOT NULL DEFAULT 0,
	remark VARCHAR(100) NOT NULL DEFAULT '',
	createTime INT NOT NULL DEFAULT 0,
	updateTime INT NOT NULL DEFAULT 0,
	PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

func setupBatch2IsolatedDB(t *testing.T, taskDDL string) {
	t.Helper()
	baseDSN := os.Getenv(testMySQLDSNEnv)
	if baseDSN == "" {
		t.Skipf("%s is not set; skipping real MySQL integration test", testMySQLDSNEnv)
	}
	baseCfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("mysql.ParseDSN() error = %v", err)
	}
	dbName := fmt.Sprintf("crocodile_exec_b2_%d", time.Now().UnixNano())
	adminCfg := *baseCfg
	adminCfg.DBName = ""
	adminDB, err := sql.Open("mysql", adminCfg.FormatDSN())
	if err != nil {
		t.Fatalf("sql.Open(admin) error = %v", err)
	}
	if err := adminDB.Ping(); err != nil {
		_ = adminDB.Close()
		t.Fatalf("admin Ping() error = %v", err)
	}
	if _, err := adminDB.Exec("CREATE DATABASE `" + dbName + "` CHARACTER SET utf8mb4"); err != nil {
		_ = adminDB.Close()
		t.Fatalf("CREATE DATABASE error = %v", err)
	}
	t.Cleanup(func() {
		db.CloseDb()
		_, _ = adminDB.Exec("DROP DATABASE IF EXISTS `" + dbName + "`")
		_ = adminDB.Close()
	})
	testCfg := *baseCfg
	testCfg.DBName = dbName
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(testCfg.FormatDSN()),
		db.MaxIdleConnection(6),
		db.MaxOpenConnection(30),
	); err != nil {
		t.Fatalf("db.NewDb() error = %v", err)
	}
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, taskDDL); err != nil {
		t.Fatalf("create crocodile_task error = %v", err)
	}
}

func setupBatch2DB(t *testing.T) {
	t.Helper()
	setupBatch2IsolatedDB(t, batch2TaskTableDDL)
	if err := ApplyPhase5Migration(context.Background()); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
}

func mustConn(t *testing.T) *sql.Conn {
	t.Helper()
	conn, err := db.GetConn(context.Background())
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	return conn
}

func insertTaskRow(t *testing.T, conn *sql.Conn, id, name, taskData, parentIDs, childIDs string, version int64) {
	t.Helper()
	_, err := conn.ExecContext(context.Background(),
		`INSERT INTO crocodile_task
		 (id,name,taskType,taskData,run,parentTaskIds,parentRunParallel,childTaskIds,childRunParallel,
		  timeout,alarmUserIds,routePolicy,expectCode,expectContent,alarmStatus,createByID,hostGroupID,remark,
		  version,createTime,updateTime)
		 VALUES (?,?,?,?,true,?,false,?,false,30,'',1,0,'',0,'u1','hg1','',?,1,1)`,
		id, name, 1, taskData, parentIDs, childIDs, version)
	if err != nil {
		t.Fatalf("insert task %s error = %v", id, err)
	}
}

func setupBatch2Tree(t *testing.T, conn *sql.Conn) {
	t.Helper()
	insertTaskRow(t, conn, "90", "parent", `{"command":"echo parent"}`, "", "", 2)
	insertTaskRow(t, conn, "100", "root", `{"command":"echo root"}`, "90", "200", 3)
	insertTaskRow(t, conn, "200", "child", `{"command":"echo child"}`, "", "", 1)
}

func manualRootKey(t *testing.T, taskID, requestID string) RootKey {
	t.Helper()
	body := fmt.Sprintf(`{"task_id":%q,"request_id":%q}`, taskID, requestID)
	req, err := ParseAPIRequestRaw([]byte(body), TriggerManual)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw() error = %v", err)
	}
	key, err := BuildAPIRequestKey(req)
	if err != nil {
		t.Fatalf("BuildAPIRequestKey() error = %v", err)
	}
	return key
}

func countRows(t *testing.T, conn *sql.Conn, query string, args ...interface{}) int {
	t.Helper()
	var n int
	if err := conn.QueryRowContext(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count query %q error = %v", query, err)
	}
	return n
}

func TestPhase5TaskVersionMigrationBackfillsHistoricalRows(t *testing.T) {
	setupBatch2IsolatedDB(t, legacyTaskTableDDL)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	if _, err := conn.ExecContext(ctx,
		`INSERT INTO crocodile_task (id,name,taskType,taskData,run) VALUES ('500','legacy',1,'{}',true)`); err != nil {
		t.Fatalf("insert legacy task error = %v", err)
	}
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
	var version int64
	if err := conn.QueryRowContext(ctx, "SELECT version FROM crocodile_task WHERE id = '500'").Scan(&version); err != nil {
		t.Fatalf("query version error = %v", err)
	}
	if version != 1 {
		t.Fatalf("historical task version = %d, want 1", version)
	}
	// Re-running migration is idempotent and must not change the version.
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("second ApplyPhase5Migration() error = %v", err)
	}
	if err := conn.QueryRowContext(ctx, "SELECT version FROM crocodile_task WHERE id = '500'").Scan(&version); err != nil {
		t.Fatalf("query version after rerun error = %v", err)
	}
	if version != 1 {
		t.Fatalf("version after rerun = %d, want 1", version)
	}
	var snapshotTable int
	if err := conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crocodile_execution_snapshot'").
		Scan(&snapshotTable); err != nil {
		t.Fatalf("query snapshot table error = %v", err)
	}
	if snapshotTable != 1 {
		t.Fatalf("snapshot table count = %d, want 1", snapshotTable)
	}
}

func TestRootCreateManualSnapshotAndReplay(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)

	creator := NewRootCreator()
	key := manualRootKey(t, "100", "req-manual-1")
	root, created, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot() error = %v", err)
	}
	if !created {
		t.Fatal("created = false, want true")
	}
	wantRootID := ComputeRootExecutionIDFromFrame(key.IdempotencyKey)
	if root.RootExecutionID != wantRootID || root.TaskID != "100" || root.Trigger != TriggerManual ||
		root.RequestID != "req-manual-1" || root.RequestDigest != key.RequestDigest ||
		root.RequestDigestVersion != 1 || root.TaskVersion != 3 || root.Status != RootPending ||
		root.ConcurrencyDecision != concurrencyDecisionStarted || root.ConcurrencyPolicy != PolicySkip ||
		root.SnapshotID == "" || root.ExpectedNodeCount != 3 || root.ShardID != ShardOfTask("100") {
		t.Fatalf("root = %+v", root)
	}

	snapRepo := NewMySQLExecutionSnapshotRepo()
	snap, err := snapRepo.GetByRootID(ctx, root.RootExecutionID)
	if err != nil {
		t.Fatalf("GetByRootID() error = %v", err)
	}
	if snap.TaskID != "100" || snap.TaskVersion != 3 || snap.SnapshotID != root.SnapshotID || snap.SourceSnapshotID != "" {
		t.Fatalf("snapshot = %+v", snap)
	}
	cfg, err := snap.DecodeSnapshotConfig()
	if err != nil {
		t.Fatalf("DecodeSnapshotConfig() error = %v", err)
	}
	if len(cfg.Nodes) != 3 || cfg.Nodes[0].NodePath != "parent/0/90" || cfg.Nodes[1].NodePath != "master/100" ||
		cfg.Nodes[2].NodePath != "child/0/200" || cfg.Nodes[1].TaskVersion != 3 ||
		string(cfg.Nodes[1].TaskData) != `{"command":"echo root"}` || cfg.ConcurrencyPolicy != PolicySkip {
		t.Fatalf("snapshot config = %+v", cfg)
	}

	nodeRepo := NewMySQLNodeExecutionRepo()
	nodes, err := nodeRepo.ListByRoot(ctx, root.RootExecutionID)
	if err != nil {
		t.Fatalf("ListByRoot() error = %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("len(nodes) = %d, want 3", len(nodes))
	}
	for _, n := range nodes {
		if n.Status != NodePending || n.SnapshotID != root.SnapshotID || n.ShardID != root.ShardID ||
			n.NodeRetrySeq != 0 || n.NodeExecutionID != ComputeNodeExecutionID(root.RootExecutionID, n.NodePath, n.TaskID, 0) {
			t.Fatalf("node = %+v", n)
		}
	}

	// Replay same idempotent request: no new Root/Snapshot/Node.
	replay, created2, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if err != nil {
		t.Fatalf("replay error = %v", err)
	}
	if created2 || replay.RootExecutionID != root.RootExecutionID || replay.SnapshotID != root.SnapshotID {
		t.Fatalf("replay = %+v created=%v", replay, created2)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 1 {
		t.Fatalf("root count after replay = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 1 {
		t.Fatalf("snapshot count after replay = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 3 {
		t.Fatalf("node count after replay = %d, want 3", got)
	}

	// Same RequestID, different content (digest mismatch) -> conflict.
	conflictKey := key
	conflictKey.RequestDigest = strings.Repeat("a", 64)
	if _, _, err := creator.CreateRootWithSnapshot(ctx, conflictKey, PolicySkip); !errors.Is(err, ErrIdempotencyKeyConflict) {
		t.Fatalf("digest conflict err = %v, want ErrIdempotencyKeyConflict", err)
	}
	// Stored row untouched.
	again, err := snapRepo.GetByRootID(ctx, root.RootExecutionID)
	if err != nil || again.TaskVersion != 3 {
		t.Fatalf("snapshot changed after conflict: %+v err=%v", again, err)
	}
}

func TestRootCreateTaskConfigChangeIsolatedSnapshotsAndVersions(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	creator := NewRootCreator()

	key1 := manualRootKey(t, "100", "req-v1")
	root1, _, err := creator.CreateRootWithSnapshot(ctx, key1, PolicyAllow)
	if err != nil {
		t.Fatalf("create root1 error = %v", err)
	}
	if root1.TaskVersion != 3 {
		t.Fatalf("root1 task version = %d, want 3", root1.TaskVersion)
	}

	// Modify task definition and bump its version as ChangeTask does.
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_task SET name='root-v2', taskData='{\"command\":\"echo root v2\"}', childTaskIds='', version=version+1 WHERE id='100'"); err != nil {
		t.Fatalf("update task error = %v", err)
	}
	var newVersion int64
	if err := conn.QueryRowContext(ctx, "SELECT version FROM crocodile_task WHERE id='100'").Scan(&newVersion); err != nil {
		t.Fatalf("query version error = %v", err)
	}
	if newVersion != 4 {
		t.Fatalf("task version = %d, want 4", newVersion)
	}

	key2 := manualRootKey(t, "100", "req-v2")
	root2, _, err := creator.CreateRootWithSnapshot(ctx, key2, PolicyAllow)
	if err != nil {
		t.Fatalf("create root2 error = %v", err)
	}
	if root2.TaskVersion != 4 || root2.SnapshotID == root1.SnapshotID {
		t.Fatalf("root2 = %+v, root1 snapshot = %+v", root2, root1)
	}
	snapRepo := NewMySQLExecutionSnapshotRepo()
	snap1, err := snapRepo.GetByRootID(ctx, root1.RootExecutionID)
	if err != nil {
		t.Fatalf("get snap1 error = %v", err)
	}
	cfg1, err := snap1.DecodeSnapshotConfig()
	if err != nil {
		t.Fatalf("decode snap1 error = %v", err)
	}
	if snap1.TaskVersion != 3 || cfg1.RootTaskVersion != 3 || cfg1.Nodes[1].Name != "root" ||
		string(cfg1.Nodes[1].TaskData) != `{"command":"echo root"}` || len(cfg1.Nodes) != 3 {
		t.Fatalf("old snapshot changed after task update: %+v nodes=%+v", snap1, cfg1.Nodes)
	}
	snap2, err := snapRepo.GetByRootID(ctx, root2.RootExecutionID)
	if err != nil {
		t.Fatalf("get snap2 error = %v", err)
	}
	cfg2, err := snap2.DecodeSnapshotConfig()
	if err != nil {
		t.Fatalf("decode snap2 error = %v", err)
	}
	// childTaskIds was cleared but parentTaskIds still references task 90, so
	// the new tree consists of parent/0/90 (unchanged) and master/100 (v2).
	if snap2.TaskVersion != 4 || cfg2.RootTaskVersion != 4 || len(cfg2.Nodes) != 2 ||
		cfg2.Nodes[0].NodePath != "parent/0/90" || cfg2.Nodes[1].Name != "root-v2" ||
		string(cfg2.Nodes[1].TaskData) != `{"command":"echo root v2"}` {
		t.Fatalf("new snapshot = %+v nodes=%+v", snap2, cfg2.Nodes)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 2 {
		t.Fatalf("snapshot count = %d, want 2", got)
	}
}

func TestRootCreateAutoTriggerAndConcurrencyPolicySkip(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	creator := NewRootCreator()

	autoKey, err := BuildAutoRootKey("100", 1700000000000)
	if err != nil {
		t.Fatalf("BuildAutoRootKey() error = %v", err)
	}
	autoRoot, created, err := creator.CreateRootWithSnapshot(ctx, autoKey, PolicySkip)
	if err != nil {
		t.Fatalf("auto create error = %v", err)
	}
	if !created || autoRoot.Trigger != TriggerAuto || autoRoot.RequestID != "" ||
		autoRoot.RequestDigest != "" || autoRoot.RequestDigestVersion != 0 ||
		autoRoot.Status != RootPending || autoRoot.ExpectedNodeCount != 3 {
		t.Fatalf("auto root = %+v created=%v", autoRoot, created)
	}
	replay, created2, err := creator.CreateRootWithSnapshot(ctx, autoKey, PolicySkip)
	if err != nil {
		t.Fatalf("auto replay error = %v", err)
	}
	if created2 || replay.RootExecutionID != autoRoot.RootExecutionID {
		t.Fatalf("auto replay = %+v created=%v", replay, created2)
	}

	// Second different auto plan_time while active root exists: skip policy.
	autoKey2, err := BuildAutoRootKey("100", 1700000000001)
	if err != nil {
		t.Fatalf("BuildAutoRootKey() error = %v", err)
	}
	skipped, created3, err := creator.CreateRootWithSnapshot(ctx, autoKey2, PolicySkip)
	if err != nil {
		t.Fatalf("skip create error = %v", err)
	}
	if !created3 || skipped.Status != RootSkipped || skipped.ConcurrencyDecision != concurrencyDecisionSkipped ||
		skipped.BlockingRootID != autoRoot.RootExecutionID || skipped.ExpectedNodeCount != 0 || skipped.SkippedReason == "" {
		t.Fatalf("skipped root = %+v", skipped)
	}
	nodeRepo := NewMySQLNodeExecutionRepo()
	nodes, err := nodeRepo.ListByRoot(ctx, skipped.RootExecutionID)
	if err != nil {
		t.Fatalf("ListByRoot(skipped) error = %v", err)
	}
	if len(nodes) != 0 {
		t.Fatalf("skipped root nodes = %d, want 0", len(nodes))
	}
}

func TestRootCreateConcurrentSameIdempotentRequest(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	insertTaskRow(t, conn, "300", "solo", `{"command":"echo"}`, "", "", 1)
	creator := NewRootCreator()
	key := manualRootKey(t, "300", "req-concurrent")
	wantRootID := ComputeRootExecutionIDFromFrame(key.IdempotencyKey)

	const workers = 8
	var wg sync.WaitGroup
	var createdCount int32
	rootIDs := make(chan string, workers)
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			root, created, err := creator.CreateRootWithSnapshot(ctx, key, PolicyAllow)
			if err != nil {
				errs <- err
				return
			}
			if created {
				atomic.AddInt32(&createdCount, 1)
			}
			rootIDs <- root.RootExecutionID
		}()
	}
	wg.Wait()
	close(rootIDs)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent same-key error = %v", err)
	}
	for id := range rootIDs {
		if id != wantRootID {
			t.Fatalf("root id = %s, want %s", id, wantRootID)
		}
	}
	if got := atomic.LoadInt32(&createdCount); got != 1 {
		t.Fatalf("createdCount = %d, want exactly 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 1 {
		t.Fatalf("root count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 1 {
		t.Fatalf("snapshot count = %d, want 1", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 1 {
		t.Fatalf("node count = %d, want 1", got)
	}
}

func TestRootCreateConcurrentDifferentRequestsQueuePolicy(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	creator := NewRootCreator()

	const workers = 6
	var wg sync.WaitGroup
	results := make(chan *RootExecution, workers)
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		key := manualRootKey(t, "100", fmt.Sprintf("req-queue-%d", i))
		wg.Add(1)
		go func(k RootKey) {
			defer wg.Done()
			root, _, err := creator.CreateRootWithSnapshot(ctx, k, PolicyQueue)
			if err != nil {
				errs <- err
				return
			}
			results <- root
		}(key)
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent queue error = %v", err)
	}
	var pending, queued int
	var blocking string
	seqs := map[int64]bool{}
	for r := range results {
		switch r.Status {
		case RootPending:
			pending++
			blocking = r.RootExecutionID
			if r.ExpectedNodeCount != 3 {
				t.Fatalf("pending expected nodes = %d, want 3", r.ExpectedNodeCount)
			}
		case RootQueued:
			queued++
			if r.BlockingRootID == "" || r.QueueSeq <= 0 || r.ExpectedNodeCount != 0 {
				t.Fatalf("queued root = %+v", r)
			}
			if seqs[r.QueueSeq] {
				t.Fatalf("duplicate queue_seq %d", r.QueueSeq)
			}
			seqs[r.QueueSeq] = true
		default:
			t.Fatalf("unexpected status %s in %+v", r.Status, r)
		}
	}
	if pending != 1 || queued != workers-1 {
		t.Fatalf("pending=%d queued=%d, want 1 and %d", pending, queued, workers-1)
	}
	// Queue sequences must be contiguous 1..workers-1 under task lock.
	for i := 1; i <= workers-1; i++ {
		if !seqs[int64(i)] {
			t.Fatalf("missing queue_seq %d; got %v", i, seqs)
		}
	}
	// Only pending root has nodes; queue status roots have none.
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_node_execution"); got != 3 {
		t.Fatalf("node count = %d, want 3 (only pending root)", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution WHERE status='Queued' AND blocking_root_execution_id=?", blocking); got != workers-1 {
		t.Fatalf("queued blocking count = %d, want %d", got, workers-1)
	}
}

func TestRootCreateRollbackOnMidTransactionFailure(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	setupBatch2Tree(t, conn)
	creator := NewRootCreator()
	key := manualRootKey(t, "100", "req-rollback")
	rootID := ComputeRootExecutionIDFromFrame(key.IdempotencyKey)

	// Pre-create a conflicting node row for this Root so Snapshot and Root
	// inserts succeed but node expansion hits a duplicate primary key.
	nodeRepo := NewMySQLNodeExecutionRepo()
	blockingNode := &NodeExecution{
		NodeExecutionID: ComputeNodeExecutionID(rootID, "master/100", "100", 0),
		RootExecutionID: rootID,
		NodePath:        "master/100",
		NodeRetrySeq:    0,
		SnapshotID:      "preexisting",
		TaskID:          "100",
		Role:            NodeRoleMaster,
		ShardID:         1,
		Status:          NodePending,
		CreatedAt:       1,
		UpdatedAt:       1,
	}
	if err := nodeRepo.Insert(ctx, blockingNode); err != nil {
		t.Fatalf("pre-insert node error = %v", err)
	}

	_, _, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if !errors.Is(err, ErrNodeExecutionIDConflict) {
		t.Fatalf("mid-tx failure err = %v, want ErrNodeExecutionIDConflict", err)
	}
	// Root and Snapshot must have been rolled back.
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 0 {
		t.Fatalf("root rows after rollback = %d, want 0", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 0 {
		t.Fatalf("snapshot rows after rollback = %d, want 0", got)
	}
	// Existing Root/Node data must remain untouched.
	gotNode, err := nodeRepo.Get(ctx, blockingNode.NodeExecutionID)
	if err != nil || gotNode.SnapshotID != "preexisting" {
		t.Fatalf("pre-existing node changed: %+v err=%v", gotNode, err)
	}
	// Task tree untouched; retry without blocker should succeed cleanly.
	if _, err := conn.ExecContext(ctx, "DELETE FROM crocodile_node_execution WHERE node_execution_id = ?", blockingNode.NodeExecutionID); err != nil {
		t.Fatalf("delete blocker error = %v", err)
	}
	root, created, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip)
	if err != nil || !created || root.RootExecutionID != rootID {
		t.Fatalf("clean retry = %+v created=%v err=%v", root, created, err)
	}
}

func TestRootCreateMissingTaskAndIncompleteTree(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	creator := NewRootCreator()

	key := manualRootKey(t, "999", "req-missing")
	if _, _, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing task err = %v, want ErrTaskNotFound", err)
	}
	// Root references a missing child task.
	insertTaskRow(t, conn, "400", "root-missing-child", `{"command":"echo"}`, "", "401", 1)
	key2 := manualRootKey(t, "400", "req-incomplete")
	if _, _, err := creator.CreateRootWithSnapshot(ctx, key2, PolicySkip); !errors.Is(err, ErrSnapshotIncomplete) {
		t.Fatalf("incomplete snapshot err = %v, want ErrSnapshotIncomplete", err)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution"); got != 0 {
		t.Fatalf("root rows = %d, want 0", got)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_execution_snapshot"); got != 0 {
		t.Fatalf("snapshot rows = %d, want 0", got)
	}

	// Invalid TaskID / identity mismatch / unsupported trigger.
	bad := RootKey{TaskID: "0123", Trigger: TriggerManual, RequestID: "r", RequestDigestVersion: 1, RequestDigest: strings.Repeat("a", 64)}
	if _, _, err := creator.CreateRootWithSnapshot(ctx, bad, PolicySkip); !errors.Is(err, ErrInvalidTaskID) {
		t.Fatalf("invalid task id err = %v", err)
	}
	if _, _, err := creator.CreateRootWithSnapshot(ctx, RootKey{TaskID: "400", Trigger: TriggerManual, RequestID: "r", RequestDigestVersion: 1, RequestDigest: strings.Repeat("a", 64), IdempotencyKey: []byte{1, 2, 3}}, PolicySkip); !errors.Is(err, ErrInvalidIdentity) {
		t.Fatalf("identity mismatch err = %v", err)
	}
	// P5：retry Root 已支持创建，但必须携带 retry_of_root_execution_id；
	// 缺少必需身份字段时按无效请求拒绝且不落库。
	if _, _, err := creator.CreateRootWithSnapshot(ctx, RootKey{TaskID: "400", Trigger: TriggerRetry, RequestID: "r", RequestDigestVersion: 1, RequestDigest: strings.Repeat("a", 64)}, PolicySkip); !errors.Is(err, ErrInvalidRequestParam) {
		t.Fatalf("retry creation err = %v, want ErrInvalidRequestParam", err)
	}
}

func TestRootCreateExistingStoredDigestVersions(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	insertTaskRow(t, conn, "300", "solo", `{"command":"echo"}`, "", "", 1)
	creator := NewRootCreator()
	rootRepo := NewMySQLRootExecutionRepo()

	key := manualRootKey(t, "300", "req-version")
	rootID := ComputeRootExecutionIDFromFrame(key.IdempotencyKey)
	// Store an API row with digest version 0.
	existing := &RootExecution{
		RootExecutionID:      rootID,
		TaskID:               "300",
		Trigger:              TriggerManual,
		RequestID:            "req-version",
		IdempotencyKey:       key.IdempotencyKey,
		RequestDigest:        "",
		RequestDigestVersion: 0,
		SnapshotID:           "snap-old",
		TaskVersion:          1,
		ShardID:              1,
		Status:               RootPending,
		ConcurrencyPolicy:    PolicySkip,
		ConcurrencyDecision:  concurrencyDecisionStarted,
		CreatedAt:            1,
		UpdatedAt:            1,
	}
	if err := rootRepo.Insert(ctx, existing); err != nil {
		t.Fatalf("insert existing root error = %v", err)
	}
	if _, _, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip); !errors.Is(err, ErrIdempotencyDigestVersionUnsupported) {
		t.Fatalf("API stored version 0 err = %v, want ErrIdempotencyDigestVersionUnsupported", err)
	}
	// Stored unknown version.
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_task_execution SET request_digest_version = 9 WHERE root_execution_id = ?", rootID); err != nil {
		t.Fatalf("update version error = %v", err)
	}
	if _, _, err := creator.CreateRootWithSnapshot(ctx, key, PolicySkip); !errors.Is(err, ErrIdempotencyDigestVersionUnsupported) {
		t.Fatalf("API stored version 9 err = %v, want ErrIdempotencyDigestVersionUnsupported", err)
	}
}

func TestSnapshotRepositoryDirectAndValidation(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	snapRepo := NewMySQLExecutionSnapshotRepo()

	cfg := testSnapshotConfig(t, PolicySkip)
	snap, err := NewUnsavedSnapshot("R-direct", "snap-direct", "", 1700000000, cfg)
	if err != nil {
		t.Fatalf("NewUnsavedSnapshot() error = %v", err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return snapRepo.InsertTx(ctx, tx, snap, cfg)
	}); err != nil {
		t.Fatalf("InsertTx() error = %v", err)
	}
	got, err := snapRepo.Get(ctx, "snap-direct")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.SnapshotID != "snap-direct" || got.RootExecutionID != "R-direct" || got.TaskVersion != 3 ||
		len(got.NodeVersions) != 3 || got.NodeVersions["90"] != 2 {
		t.Fatalf("snap = %+v", got)
	}
	if _, err := snapRepo.Get(ctx, "snap-missing"); !errors.Is(err, ErrSnapshotNotFound) {
		t.Fatalf("missing snapshot err = %v, want ErrSnapshotNotFound", err)
	}
	// Duplicate root snapshot rejected.
	cfg2 := testSnapshotConfig(t, PolicySkip)
	snap2, err := NewUnsavedSnapshot("R-direct", "snap-direct-2", "", 1700000001, cfg2)
	if err != nil {
		t.Fatalf("NewUnsavedSnapshot() error = %v", err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return snapRepo.InsertTx(ctx, tx, snap2, cfg2)
	}); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("duplicate snapshot err = %v, want ErrSnapshotConflict", err)
	}
	// Corrupt persisted config_json must fail explicitly on read.
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_execution_snapshot SET config_json = ? WHERE snapshot_id = 'snap-direct'",
		[]byte(`{"schema_version":2}`)); err != nil {
		t.Fatalf("corrupt snapshot error = %v", err)
	}
	if _, err := snapRepo.Get(ctx, "snap-direct"); !errors.Is(err, ErrSnapshotIncompatible) {
		t.Fatalf("incompatible snapshot read err = %v, want ErrSnapshotIncompatible", err)
	}
}

func TestRootCreateConcurrentTaskVersionChangeConsistency(t *testing.T) {
	setupBatch2DB(t)
	ctx := context.Background()
	conn := mustConn(t)
	defer conn.Close()
	insertTaskRow(t, conn, "500", "versioned", `{"command":"echo 0"}`, "", "", 1)
	creator := NewRootCreator()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		c, err := db.GetConn(ctx)
		if err != nil {
			return
		}
		defer c.Close()
		for v := 1; v <= 20; v++ {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = c.ExecContext(ctx,
				"UPDATE crocodile_task SET version = version + 1, name = ? WHERE id = '500'", fmt.Sprintf("v%d", v))
			time.Sleep(time.Millisecond)
		}
	}()

	const creations = 10
	keys := make([]RootKey, 0, creations)
	for i := 0; i < creations; i++ {
		key := manualRootKey(t, "500", fmt.Sprintf("req-ver-%d", i))
		keys = append(keys, key)
	}
	var roots []*RootExecution
	for _, key := range keys {
		root, _, err := creator.CreateRootWithSnapshot(ctx, key, PolicyAllow)
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("create under concurrent version change error = %v", err)
		}
		roots = append(roots, root)
	}
	close(stop)
	wg.Wait()

	snapRepo := NewMySQLExecutionSnapshotRepo()
	for _, root := range roots {
		snap, err := snapRepo.GetByRootID(ctx, root.RootExecutionID)
		if err != nil {
			t.Fatalf("GetByRootID(%s) error = %v", root.RootExecutionID, err)
		}
		cfg, err := snap.DecodeSnapshotConfig()
		if err != nil {
			t.Fatalf("DecodeSnapshotConfig() error = %v", err)
		}
		if root.TaskVersion != snap.TaskVersion || root.TaskVersion != cfg.RootTaskVersion ||
			root.TaskVersion != cfg.Nodes[0].TaskVersion {
			t.Fatalf("root/snapshot version mismatch: root=%d snap=%d config=%d node=%d",
				root.TaskVersion, snap.TaskVersion, cfg.RootTaskVersion, cfg.Nodes[0].TaskVersion)
		}
		if root.TaskVersion < 1 {
			t.Fatalf("invalid root task version %d", root.TaskVersion)
		}
	}
}
