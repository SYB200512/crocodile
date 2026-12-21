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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/tasktype"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const workerTestMySQLDSNEnv = "CROCODILE_TEST_MYSQL_DSN"

const workerTaskTableDDL = `CREATE TABLE crocodile_task (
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

// setupWorkerTestDB 创建隔离的真实 MySQL 数据库，初始化 phase5 台账并插入
// 根任务树（90 -> 100 -> 200），返回连接该隔离库的 DSN。
func setupWorkerTestDB(t *testing.T) string {
	t.Helper()
	baseDSN := os.Getenv(workerTestMySQLDSNEnv)
	if baseDSN == "" {
		t.Skipf("%s is not set; skipping real MySQL Worker integration test", workerTestMySQLDSNEnv)
	}
	baseCfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("mysql.ParseDSN() error = %v", err)
	}
	dbName := fmt.Sprintf("crocodile_sched_p4_%d", time.Now().UnixNano())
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
	dsn := testCfg.FormatDSN()
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(dsn),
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
	if _, err := conn.ExecContext(ctx, workerTaskTableDDL); err != nil {
		_ = conn.Close()
		t.Fatalf("create crocodile_task error = %v", err)
	}
	_ = conn.Close()
	if err := execution.ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() after migration error = %v", err)
	}
	defer conn.Close()
	for _, row := range []struct {
		id, name, data, parents, children string
		version                           int64
	}{
		{"90", "parent", `{"command":"echo parent"}`, "", "", 2},
		{"100", "root", `{"command":"echo root"}`, "90", "200", 3},
		{"200", "child", `{"command":"echo child"}`, "", "", 1},
	} {
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO crocodile_task
			 (id,name,taskType,taskData,run,parentTaskIds,parentRunParallel,childTaskIds,childRunParallel,
			  timeout,alarmUserIds,routePolicy,expectCode,expectContent,alarmStatus,createByID,hostGroupID,remark,
			  version,createTime,updateTime)
			 VALUES (?,?,?,?,true,?,false,?,false,30,'',1,0,'',0,'u1','hg1','',?,1,1)`,
			row.id, row.name, 1, row.data, row.parents, row.children, row.version); err != nil {
			t.Fatalf("insert task %s error = %v", row.id, err)
		}
	}
	return dsn
}

func activateWorkerTestFence(t *testing.T, token uint64) {
	t.Helper()
	shard := execution.ShardOfTask("100")
	ok, err := execution.NewMySQLShardFenceRepo().Activate(context.Background(), shard, token, "owner-a", "inst-a")
	if err != nil || !ok {
		t.Fatalf("Activate(shard=%d, token=%d) = (%v, %v)", shard, token, ok, err)
	}
}

func createWorkerTestRoot(t *testing.T, requestID string, policy execution.ConcurrencyPolicy) *execution.RootExecution {
	t.Helper()
	body := fmt.Sprintf(`{"task_id":"100","request_id":%q}`, requestID)
	req, err := execution.ParseAPIRequestRaw([]byte(body), execution.TriggerManual)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw() error = %v", err)
	}
	key, err := execution.BuildAPIRequestKey(req)
	if err != nil {
		t.Fatalf("BuildAPIRequestKey() error = %v", err)
	}
	root, created, err := execution.NewRootCreator().CreateRootWithSnapshot(context.Background(), key, policy)
	if err != nil || !created {
		t.Fatalf("CreateRootWithSnapshot(%s) = (%+v, %v, %v)", requestID, root, created, err)
	}
	return root
}

func createWorkerTestDispatchedNode(t *testing.T, requestID string, token uint64) (*execution.RootExecution, execution.NodeExecution) {
	t.Helper()
	root := createWorkerTestRoot(t, requestID, execution.PolicyAllow)
	nodes, err := execution.NewMySQLNodeExecutionRepo().ListByRoot(context.Background(), root.RootExecutionID)
	if err != nil || len(nodes) != 3 {
		t.Fatalf("ListByRoot(%s) = (%d, %v)", requestID, len(nodes), err)
	}
	node := nodes[0]
	ok, err := execution.NewMySQLNodeExecutionRepo().DispatchNode(context.Background(), node.NodeExecutionID, token, "owner-a", "worker-1")
	if err != nil || !ok {
		t.Fatalf("DispatchNode(%s) = (%v, %v)", requestID, ok, err)
	}
	got, err := execution.NewMySQLNodeExecutionRepo().Get(context.Background(), node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(dispatched %s) error = %v", requestID, err)
	}
	return root, *got
}

func workerTaskReq(root *execution.RootExecution, node execution.NodeExecution, token uint64) *pb.TaskReq {
	return &pb.TaskReq{
		TaskId:          node.TaskID,
		TaskType:        1,
		TaskData:        []byte(`{"command":"echo test"}`),
		RootExecutionId: root.RootExecutionID,
		NodeExecutionId: node.NodeExecutionID,
		NodePath:        node.NodePath,
		SnapshotId:      node.SnapshotID,
		ShardId:         int32(node.ShardID),
		FencingToken:    token,
		DispatchAttempt: uint32(node.DispatchAttempt),
	}
}

func workerAcceptReq(root *execution.RootExecution, node execution.NodeExecution, token uint64, workerID, runID string) execution.NodeAcceptRequest {
	return execution.NodeAcceptRequest{
		RootExecutionID: root.RootExecutionID,
		NodeExecutionID: node.NodeExecutionID,
		NodePath:        node.NodePath,
		SnapshotID:      node.SnapshotID,
		TaskID:          node.TaskID,
		TaskType:        1,
		TaskData:        []byte(`{"command":"echo test"}`),
		ShardID:         node.ShardID,
		FencingToken:    token,
		DispatchAttempt: node.DispatchAttempt,
		WorkerID:        workerID,
		WorkerRunID:     runID,
		LeaseTTL:        30 * time.Second,
	}
}

func withWorkerRuntime(t *testing.T, rt *workerRuntime) {
	t.Helper()
	if rt != nil && rt.spool == nil {
		rt.spool = newResultSpool(filepath.Join(t.TempDir(), "worker-results"))
	}
	oldRT := getWorkerRuntime()
	workerRTMu.Lock()
	oldCache := runningtask
	runningtask = newRunningCache()
	workerRTMu.Unlock()
	setWorkerRuntime(rt)
	t.Cleanup(func() {
		setWorkerRuntime(oldRT)
		workerRTMu.Lock()
		runningtask = oldCache
		workerRTMu.Unlock()
	})
}

func withWorkerGlobalsReset(t *testing.T) {
	t.Helper()
	oldRT := getWorkerRuntime()
	oldConf := config.CoreConf
	workerRTMu.Lock()
	oldCache := runningtask
	runningtask = newRunningCache()
	workerRTMu.Unlock()
	setWorkerRuntime(nil)
	t.Cleanup(func() {
		setWorkerRuntime(oldRT)
		config.CoreConf = oldConf
		workerRTMu.Lock()
		runningtask = oldCache
		workerRTMu.Unlock()
	})
}

type testTaskRunner struct {
	typeName string
	run      func(ctx context.Context) io.ReadCloser
}

func (r *testTaskRunner) Run(ctx context.Context) io.ReadCloser { return r.run(ctx) }
func (r *testTaskRunner) Type() string {
	if r.typeName == "" {
		return "test"
	}
	return r.typeName
}

func withGetTaskRunner(t *testing.T, fn func(*pb.TaskReq) (tasktype.TaskRuner, error)) {
	t.Helper()
	old := getTaskRunner
	getTaskRunner = fn
	t.Cleanup(func() { getTaskRunner = old })
}

func outputRunnerFactory(counter *int32, output string) func(*pb.TaskReq) (tasktype.TaskRuner, error) {
	return func(*pb.TaskReq) (tasktype.TaskRuner, error) {
		return &testTaskRunner{run: func(ctx context.Context) io.ReadCloser {
			if counter != nil {
				atomic.AddInt32(counter, 1)
			}
			return io.NopCloser(strings.NewReader(output))
		}}, nil
	}
}

type testRunTaskStream struct {
	ctx context.Context
	mu  sync.Mutex
	all []*pb.TaskResp
}

func (s *testRunTaskStream) Send(resp *pb.TaskResp) error {
	cp := *resp
	if resp.Resp != nil {
		cp.Resp = append([]byte(nil), resp.Resp...)
	}
	s.mu.Lock()
	s.all = append(s.all, &cp)
	s.mu.Unlock()
	return nil
}
func (s *testRunTaskStream) SetHeader(metadata.MD) error  { return nil }
func (s *testRunTaskStream) SendHeader(metadata.MD) error { return nil }
func (s *testRunTaskStream) SetTrailer(metadata.MD)       {}
func (s *testRunTaskStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}
func (s *testRunTaskStream) SendMsg(m interface{}) error { return nil }
func (s *testRunTaskStream) RecvMsg(m interface{}) error { return nil }

func (s *testRunTaskStream) responses() []*pb.TaskResp {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*pb.TaskResp, len(s.all))
	copy(out, s.all)
	return out
}

func (s *testRunTaskStream) last() *pb.TaskResp {
	all := s.responses()
	if len(all) == 0 {
		return nil
	}
	return all[len(all)-1]
}

func (s *testRunTaskStream) hasMessage(msg string) bool {
	for _, r := range s.responses() {
		if r.GetMessage() == msg {
			return true
		}
	}
	return false
}

func (s *testRunTaskStream) concatenatedResp() []byte {
	var out []byte
	for _, r := range s.responses() {
		out = append(out, r.GetResp()...)
	}
	return out
}

type hookWorkerStore struct {
	workerExecutionStore
	acceptNode func(context.Context, execution.NodeAcceptRequest) (execution.AcceptDecision, error)
	finishNode func(context.Context, execution.NodeFinishRequest) (bool, error)
}

func (h *hookWorkerStore) AcceptNode(ctx context.Context, req execution.NodeAcceptRequest) (execution.AcceptDecision, error) {
	if h.acceptNode != nil {
		return h.acceptNode(ctx, req)
	}
	return h.workerExecutionStore.AcceptNode(ctx, req)
}

func (h *hookWorkerStore) FinishNode(ctx context.Context, req execution.NodeFinishRequest) (bool, error) {
	if h.finishNode != nil {
		return h.finishNode(ctx, req)
	}
	return h.workerExecutionStore.FinishNode(ctx, req)
}

type blockingReadCloser struct {
	ctx context.Context
}

func (b *blockingReadCloser) Read(p []byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}
func (b *blockingReadCloser) Close() error { return nil }

func runTaskOnce(t *testing.T, req *pb.TaskReq) *testRunTaskStream {
	t.Helper()
	stream := &testRunTaskStream{ctx: context.Background()}
	ts := &TaskService{}
	if err := ts.RunTask(req, stream); err != nil {
		t.Fatalf("RunTask() error = %v", err)
	}
	return stream
}

func TestWorkerAcceptCommitBoundaryBeforeExecution(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	root, node := createWorkerTestDispatchedNode(t, "req-sched-boundary", 7)

	repo := execution.NewMySQLNodeExecutionRepo()
	acceptEntered := make(chan struct{})
	releaseAccept := make(chan struct{})
	hook := &hookWorkerStore{workerExecutionStore: repo}
	hook.acceptNode = func(ctx context.Context, req execution.NodeAcceptRequest) (execution.AcceptDecision, error) {
		close(acceptEntered)
		<-releaseAccept
		return repo.AcceptNode(ctx, req)
	}
	rt := &workerRuntime{
		workerID:    "worker-1",
		workerRunID: "run-sched-boundary",
		leaseTTL:    30 * time.Second,
		store:       hook,
		ready:       true,
	}
	withWorkerRuntime(t, rt)
	var runnerCount int32
	withGetTaskRunner(t, outputRunnerFactory(&runnerCount, "hello\n    0"))

	stream := &testRunTaskStream{ctx: context.Background()}
	done := make(chan error, 1)
	go func() {
		done <- (&TaskService{}).RunTask(workerTaskReq(root, node, 7), stream)
	}()
	select {
	case <-acceptEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("AcceptNode was not invoked")
	}
	// 接受事务尚未返回（未确认 COMMIT）：不得启动任何执行器，节点保持 Dispatched。
	if got := atomic.LoadInt32(&runnerCount); got != 0 {
		t.Fatalf("task runner started before accept commit boundary: count=%d", got)
	}
	before, err := repo.Get(context.Background(), node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(before commit) error = %v", err)
	}
	if before.Status != execution.NodeDispatched || before.WorkerID != "" {
		t.Fatalf("node mutated before accept commit: %+v", before)
	}
	close(releaseAccept)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunTask() error = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RunTask did not finish after accept commit")
	}
	if got := atomic.LoadInt32(&runnerCount); got != 1 {
		t.Fatalf("task runner count = %d, want 1", got)
	}
	all := stream.responses()
	if len(all) < 2 {
		t.Fatalf("responses = %d, want accepted + finished; %+v", len(all), all)
	}
	accepted := all[0]
	if accepted.GetPhase() != taskPhaseAccepted || accepted.GetStatus() != string(execution.NodeRunning) ||
		accepted.GetRootExecutionId() != root.RootExecutionID ||
		accepted.GetNodeExecutionId() != node.NodeExecutionID ||
		accepted.GetWorkerRunId() != "run-sched-boundary" {
		t.Fatalf("accepted response = %+v", accepted)
	}
	final := stream.last()
	if final.GetPhase() != taskPhaseFinished || final.GetStatus() != string(execution.NodeSucceeded) ||
		final.GetExitCode() != 0 || final.GetMessage() != "finished" ||
		final.GetRootExecutionId() != root.RootExecutionID ||
		final.GetNodeExecutionId() != node.NodeExecutionID ||
		!strings.Contains(string(final.GetResp()), "hello") {
		t.Fatalf("final response = %+v resp=%q", final, string(final.GetResp()))
	}
	after, err := repo.Get(context.Background(), node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(after finish) error = %v", err)
	}
	if after.Status != execution.NodeSucceeded || after.ResultCode != 0 ||
		after.ResultSummary != "hello\n    0" || after.WorkerRunID != "run-sched-boundary" ||
		after.FinishedAt == 0 || after.LastError != "" {
		t.Fatalf("final ledger node = %+v", after)
	}
}

func TestWorkerAcceptRejectionMappingNeverExecutes(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	root, node := createWorkerTestDispatchedNode(t, "req-sched-reject", 7)

	repo := execution.NewMySQLNodeExecutionRepo()
	// Activate the neighbor shard too so the wrong-shard request passes the fence
	// check and reaches Root/Node identity validation.
	otherShard := (node.ShardID + 1) % 256
	if ok, err := execution.NewMySQLShardFenceRepo().Activate(context.Background(),
		otherShard, 7, "owner-b", "inst-b"); err != nil || !ok {
		t.Fatalf("Activate(other shard=%d) = (%v, %v)", otherShard, ok, err)
	}
	rt := &workerRuntime{
		workerID:    "worker-1",
		workerRunID: "run-sched-reject",
		leaseTTL:    30 * time.Second,
		store:       repo,
		ready:       true,
	}
	withWorkerRuntime(t, rt)
	var runnerCount int32
	withGetTaskRunner(t, outputRunnerFactory(&runnerCount, "ok\n    0"))

	baseReq := workerTaskReq(root, node, 7)
	cases := []struct {
		name   string
		mutate func(*pb.TaskReq)
		reason string
	}{
		{"stale token", func(r *pb.TaskReq) { r.FencingToken = 6 }, execution.ReasonStaleFencingToken},
		{"future token", func(r *pb.TaskReq) { r.FencingToken = 8 }, execution.ReasonTokenNotActive},
		{"wrong node path", func(r *pb.TaskReq) { r.NodePath = "other/path" }, "invalid_state"},
		{"wrong snapshot", func(r *pb.TaskReq) { r.SnapshotId = "snap-other" }, "invalid_state"},
		{"wrong root", func(r *pb.TaskReq) { r.RootExecutionId = "R-other" }, "invalid_state"},
		{"wrong shard", func(r *pb.TaskReq) { r.ShardId = int32((node.ShardID + 1) % 256) }, "invalid_state"},
		{"wrong task id", func(r *pb.TaskReq) { r.TaskId = "999" }, "invalid_state"},
		{"stale dispatch attempt ok but wrong worker", nil, ""},
	}
	for _, tc := range cases {
		if tc.mutate == nil {
			continue
		}
		req := *baseReq
		tc.mutate(&req)
		stream := runTaskOnce(t, &req)
		final := stream.last()
		if final == nil || final.GetPhase() != taskPhaseRejected || final.GetMessage() != tc.reason {
			t.Fatalf("%s: final response = %+v, want rejected/%s", tc.name, final, tc.reason)
		}
	}

	// Worker identity mismatch: node already bound to another worker.
	conn, err := db.GetConn(context.Background())
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(context.Background(),
		`UPDATE crocodile_node_execution SET worker_id = ? WHERE node_execution_id = ?`,
		"worker-other", node.NodeExecutionID); err != nil {
		_ = conn.Close()
		t.Fatalf("bind other worker: %v", err)
	}
	_ = conn.Close()
	stream := runTaskOnce(t, baseReq)
	if final := stream.last(); final == nil || final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != execution.ReasonWorkerIdentityMismatch {
		t.Fatalf("worker identity mismatch response = %+v", final)
	}
	conn, err = db.GetConn(context.Background())
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(context.Background(),
		`UPDATE crocodile_node_execution SET worker_id = '' WHERE node_execution_id = ?`,
		node.NodeExecutionID); err != nil {
		_ = conn.Close()
		t.Fatalf("clear worker binding: %v", err)
	}
	_ = conn.Close()

	// Old Master request without execution identity is rejected fail-closed.
	legacyReq := &pb.TaskReq{TaskId: "100", TaskType: 1, TaskData: []byte(`{}`)}
	stream = runTaskOnce(t, legacyReq)
	if final := stream.last(); final == nil || final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != "invalid_state" {
		t.Fatalf("missing identity response = %+v", final)
	}

	// Root cancel intent rejects new acceptance.
	if _, err := execution.NewMySQLRootExecutionRepo().RequestRootCancel(context.Background(),
		root.RootExecutionID, "operator cancel"); err != nil {
		t.Fatalf("RequestRootCancel() error = %v", err)
	}
	stream = runTaskOnce(t, baseReq)
	if final := stream.last(); final == nil || final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != execution.ReasonRootCanceled {
		t.Fatalf("root canceled response = %+v", final)
	}

	// Commit outcome unknown / unavailable must never start the runner.
	hook := &hookWorkerStore{workerExecutionStore: repo}
	hook.acceptNode = func(ctx context.Context, req execution.NodeAcceptRequest) (execution.AcceptDecision, error) {
		return execution.AcceptDecision{Action: execution.AcceptUnavailable, Reason: execution.ReasonCommitUncertain},
			errors.New("commit outcome unknown")
	}
	rt.mu.Lock()
	rt.store = hook
	rt.mu.Unlock()
	stream = runTaskOnce(t, baseReq)
	if final := stream.last(); final == nil || final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != execution.ReasonCommitUncertain {
		t.Fatalf("commit uncertain response = %+v", final)
	}

	// Defensive: AcceptExecute must not be honored if AcceptNode reported an error.
	hook.acceptNode = func(ctx context.Context, req execution.NodeAcceptRequest) (execution.AcceptDecision, error) {
		return execution.AcceptDecision{Action: execution.AcceptExecute}, errors.New("tx failed")
	}
	stream = runTaskOnce(t, baseReq)
	if final := stream.last(); final == nil || final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != execution.ReasonCommitUncertain {
		t.Fatalf("execute+error response = %+v", final)
	}

	// Not ready store fails closed.
	rt.mu.Lock()
	rt.ready = false
	rt.mu.Unlock()
	stream = runTaskOnce(t, baseReq)
	if final := stream.last(); final == nil || final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != execution.ReasonExecutionStoreUnavailable {
		t.Fatalf("not ready response = %+v", final)
	}

	if got := atomic.LoadInt32(&runnerCount); got != 0 {
		t.Fatalf("task runner executed %d times across rejected requests, want 0", got)
	}
	gotNode, err := repo.Get(context.Background(), node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(node) error = %v", err)
	}
	if gotNode.Status != execution.NodeDispatched || gotNode.WorkerID != "" || gotNode.WorkerRunID != "" {
		t.Fatalf("node mutated by rejected acceptance: %+v", gotNode)
	}
}

func TestWorkerDuplicateRPCExecutesOnce(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	root, node := createWorkerTestDispatchedNode(t, "req-sched-dup", 7)
	repo := execution.NewMySQLNodeExecutionRepo()
	rt := &workerRuntime{
		workerID:    "worker-1",
		workerRunID: "run-sched-dup",
		leaseTTL:    30 * time.Second,
		store:       repo,
		ready:       true,
	}
	withWorkerRuntime(t, rt)

	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	var runnerCount int32
	withGetTaskRunner(t, func(*pb.TaskReq) (tasktype.TaskRuner, error) {
		return &testTaskRunner{run: func(ctx context.Context) io.ReadCloser {
			atomic.AddInt32(&runnerCount, 1)
			startOnce.Do(func() { close(started) })
			<-release
			return io.NopCloser(strings.NewReader("done\n    0"))
		}}, nil
	})

	req := workerTaskReq(root, node, 7)
	startBarrier := make(chan struct{})
	streams := []*testRunTaskStream{{ctx: context.Background()}, {ctx: context.Background()}}
	type runResult struct {
		idx int
		err error
	}
	doneCh := make(chan runResult, 2)
	for i := 0; i < 2; i++ {
		go func(idx int) {
			<-startBarrier
			err := (&TaskService{}).RunTask(req, streams[idx])
			doneCh <- runResult{idx: idx, err: err}
		}(i)
	}
	close(startBarrier)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("task runner did not start")
	}
	// 第一个执行实例阻塞期间，重复 RPC 必须收到 already_running 而不是再次执行。
	var firstReturned runResult
	select {
	case firstReturned = <-doneCh:
	case <-time.After(5 * time.Second):
		t.Fatal("duplicate RunTask did not return while first execution is running")
	}
	if firstReturned.err != nil {
		t.Fatalf("duplicate RunTask error = %v", firstReturned.err)
	}
	dupStream := streams[firstReturned.idx]
	if !dupStream.hasMessage(execution.ReasonAlreadyRunning) {
		t.Fatalf("duplicate stream responses = %+v, want already_running", dupStream.responses())
	}
	if got := atomic.LoadInt32(&runnerCount); got != 1 {
		t.Fatalf("runner count while duplicate handled = %d, want 1", got)
	}
	runningNode, err := repo.Get(context.Background(), node.NodeExecutionID)
	if err != nil || runningNode.Status != execution.NodeRunning ||
		runningNode.WorkerRunID != "run-sched-dup" {
		t.Fatalf("ledger while running = (%+v, %v)", runningNode, err)
	}

	close(release)
	var secondReturned runResult
	select {
	case secondReturned = <-doneCh:
		if secondReturned.err != nil {
			t.Fatalf("second RunTask error = %v", secondReturned.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("first RunTask did not finish after runner release")
	}
	if got := atomic.LoadInt32(&runnerCount); got != 1 {
		t.Fatalf("runner count after both RPCs = %d, want 1", got)
	}
	runStream := streams[secondReturned.idx]
	final := runStream.last()
	if final.GetPhase() != taskPhaseFinished || final.GetStatus() != string(execution.NodeSucceeded) ||
		final.GetExitCode() != 0 {
		t.Fatalf("executing stream final = %+v", final)
	}
	finishedNode, err := repo.Get(context.Background(), node.NodeExecutionID)
	if err != nil || finishedNode.Status != execution.NodeSucceeded {
		t.Fatalf("ledger after finish = (%+v, %v)", finishedNode, err)
	}
}

func TestWorkerQueryNodeExecutionAuthoritativeState(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	repo := execution.NewMySQLNodeExecutionRepo()
	rt := &workerRuntime{
		workerID:    "worker-1",
		workerRunID: "run-sched-query",
		leaseTTL:    30 * time.Second,
		store:       repo,
		ready:       true,
	}
	withWorkerRuntime(t, rt)
	ts := &TaskService{}
	ctx := context.Background()

	root, node := createWorkerTestDispatchedNode(t, "req-sched-query-flow", 7)
	// 在内存 runningtask 放入同名伪状态，查询必须返回主库权威状态而非内存状态。
	cache := ensureRunningCache()
	bogus := &runningEntry{
		nodeExecutionID: node.NodeExecutionID,
		taskID:          "memory-only",
		cancel:          func() {},
		done:            make(chan struct{}),
	}
	if _, ok := cache.register(bogus); !ok {
		t.Fatal("register bogus running entry failed")
	}
	defer cache.unregister(node.NodeExecutionID, bogus)

	// Pending 节点查询 -> 尚未接受。
	pendingRoot := createWorkerTestRoot(t, "req-sched-query-pending", execution.PolicyAllow)
	pendingNodes, err := repo.ListByRoot(ctx, pendingRoot.RootExecutionID)
	if err != nil || len(pendingNodes) != 3 {
		t.Fatalf("ListByRoot(pending) = (%d, %v)", len(pendingNodes), err)
	}
	resp, err := ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{
		NodeExecutionId: pendingNodes[1].NodeExecutionID,
		RootExecutionId: pendingRoot.RootExecutionID,
	})
	if err != nil || resp.GetStatus() != string(execution.NodePending) || resp.GetMessage() != "not_accepted" {
		t.Fatalf("Query Pending = (%+v, %v)", resp, err)
	}
	// Dispatched 节点（即使内存有伪 Running 记录）-> 尚未接受。
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{
		NodeExecutionId: node.NodeExecutionID,
		RootExecutionId: root.RootExecutionID,
	})
	if err != nil || resp.GetStatus() != string(execution.NodeDispatched) || resp.GetMessage() != "not_accepted" {
		t.Fatalf("Query Dispatched = (%+v, %v)", resp, err)
	}

	// Accepted -> Running。
	decision, err := repo.AcceptNode(ctx, workerAcceptReq(root, node, 7, "worker-1", "run-sched-query"))
	if err != nil || decision.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode() = (%+v, %v)", decision, err)
	}
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{
		NodeExecutionId: node.NodeExecutionID,
		RootExecutionId: root.RootExecutionID,
	})
	if err != nil || resp.GetStatus() != string(execution.NodeRunning) || resp.GetMessage() != "running" ||
		resp.GetWorkerRunId() != "run-sched-query" {
		t.Fatalf("Query Running = (%+v, %v)", resp, err)
	}

	// CancelRequested Running -> running_cancel_requested。
	if _, err := repo.CancelNodeExecution(ctx, execution.NodeCancelRequest{
		NodeExecutionID: node.NodeExecutionID,
		RootExecutionID: root.RootExecutionID,
		FencingToken:    7,
		Reason:          "cancel for query",
	}); err != nil {
		t.Fatalf("CancelNodeExecution() error = %v", err)
	}
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{
		NodeExecutionId: node.NodeExecutionID,
		RootExecutionId: root.RootExecutionID,
	})
	if err != nil || resp.GetStatus() != string(execution.NodeRunning) || resp.GetMessage() != "running_cancel_requested" {
		t.Fatalf("Query Running+cancel = (%+v, %v)", resp, err)
	}

	// Succeeded terminal exposes persisted result.
	if ok, err := repo.FinishNode(ctx, execution.NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID,
		RootExecutionID: root.RootExecutionID,
		WorkerID:        "worker-1",
		WorkerRunID:     "run-sched-query",
		ExecutionToken:  7,
		Status:          execution.NodeSucceeded,
		ResultCode:      0,
		ResultSummary:   "ok-result",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(Succeeded) = (%v, %v)", ok, err)
	}
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{
		NodeExecutionId: node.NodeExecutionID,
		RootExecutionId: root.RootExecutionID,
	})
	if err != nil || resp.GetStatus() != string(execution.NodeSucceeded) || resp.GetExitCode() != 0 ||
		resp.GetResultSummary() != "ok-result" || resp.GetMessage() != "terminal" ||
		resp.GetWorkerRunId() != "run-sched-query" {
		t.Fatalf("Query Succeeded = (%+v, %v)", resp, err)
	}

	// Failed node exposes exit code and last error.
	failRoot, failNode := createWorkerTestDispatchedNode(t, "req-sched-query-failed", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(failRoot, failNode, 7, "worker-1", "run-fail")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(fail node) = (%+v, %v)", d, err)
	}
	if ok, err := repo.FinishNode(ctx, execution.NodeFinishRequest{
		NodeExecutionID: failNode.NodeExecutionID,
		RootExecutionID: failRoot.RootExecutionID,
		WorkerID:        "worker-1",
		WorkerRunID:     "run-fail",
		ExecutionToken:  7,
		Status:          execution.NodeFailed,
		ResultCode:      2,
		LastError:       "boom",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(Failed) = (%v, %v)", ok, err)
	}
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{NodeExecutionId: failNode.NodeExecutionID})
	if err != nil || resp.GetStatus() != string(execution.NodeFailed) || resp.GetExitCode() != 2 ||
		resp.GetMessage() != "boom" {
		t.Fatalf("Query Failed = (%+v, %v)", resp, err)
	}

	// Canceled-before-accept node.
	cancelRoot, cancelNode := createWorkerTestDispatchedNode(t, "req-sched-query-canceled", 7)
	if res, err := repo.CancelNodeExecution(ctx, execution.NodeCancelRequest{
		NodeExecutionID: cancelNode.NodeExecutionID,
		RootExecutionID: cancelRoot.RootExecutionID,
		FencingToken:    7,
		Reason:          "cancel query",
	}); err != nil || res.Outcome != execution.NodeCancelOutcomeDispatchedCanceled {
		t.Fatalf("CancelNodeExecution() = (%+v, %v)", res, err)
	}
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{
		NodeExecutionId: cancelNode.NodeExecutionID,
		RootExecutionId: cancelRoot.RootExecutionID,
	})
	if err != nil || resp.GetStatus() != string(execution.NodeCanceled) ||
		resp.GetMessage() != "canceled_before_accept" {
		t.Fatalf("Query Canceled = (%+v, %v)", resp, err)
	}

	// Unknown after worker restart is surfaced with persisted last_error.
	unkRoot, unkNode := createWorkerTestDispatchedNode(t, "req-sched-query-unknown", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(unkRoot, unkNode, 7, "worker-2", "run-old")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(unknown node) = (%+v, %v)", d, err)
	}
	if _, err := repo.MarkWorkerInterrupted(ctx, "worker-2", "run-new"); err != nil {
		t.Fatalf("MarkWorkerInterrupted() error = %v", err)
	}
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{NodeExecutionId: unkNode.NodeExecutionID})
	if err != nil || resp.GetStatus() != string(execution.NodeUnknown) ||
		resp.GetMessage() != "worker_restarted_or_lost" {
		t.Fatalf("Query Unknown = (%+v, %v)", resp, err)
	}

	// Not found and identity mismatch.
	resp, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{NodeExecutionId: "node-missing"})
	if err != nil || resp.GetStatus() != "" || resp.GetMessage() != "not_found" {
		t.Fatalf("Query not found = (%+v, %v)", resp, err)
	}
	_, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{
		NodeExecutionId: node.NodeExecutionID,
		RootExecutionId: "R-wrong",
	})
	if status.Code(err) != codes.InvalidArgument || !strings.Contains(status.Convert(err).Message(), execution.ReasonNodeIdentityMismatch) {
		t.Fatalf("Query root mismatch error = %v", err)
	}
	if _, err := ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Query empty id error = %v", err)
	}

	// Store unavailable fails closed with Unavailable.
	rt.mu.Lock()
	rt.ready = false
	rt.mu.Unlock()
	_, err = ts.QueryNodeExecution(ctx, &pb.NodeQueryReq{NodeExecutionId: node.NodeExecutionID})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Query not ready error = %v, want Unavailable", err)
	}
}

func TestWorkerCancelExecutionProtocol(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	repo := execution.NewMySQLNodeExecutionRepo()
	rt := &workerRuntime{
		workerID:    "worker-1",
		workerRunID: "run-sched-cancel",
		leaseTTL:    30 * time.Second,
		store:       repo,
		ready:       true,
	}
	withWorkerRuntime(t, rt)
	ts := &TaskService{}
	ctx := context.Background()
	var runnerCount int32
	withGetTaskRunner(t, outputRunnerFactory(&runnerCount, "ok\n    0"))

	// 1) Succeeded terminal must never be overwritten by CancelExecution.
	doneRoot := createWorkerTestRoot(t, "req-sched-cancel-done", execution.PolicyAllow)
	doneNodes, _ := repo.ListByRoot(ctx, doneRoot.RootExecutionID)
	doneNode := doneNodes[0]
	if ok, err := repo.DispatchNode(ctx, doneNode.NodeExecutionID, 7, "owner-a", "worker-1"); err != nil || !ok {
		t.Fatalf("DispatchNode(done) = (%v, %v)", ok, err)
	}
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(doneRoot, doneNode, 7, "worker-1", "run-done")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(done) = (%+v, %v)", d, err)
	}
	if ok, err := repo.FinishNode(ctx, execution.NodeFinishRequest{
		NodeExecutionID: doneNode.NodeExecutionID,
		RootExecutionID: doneRoot.RootExecutionID,
		WorkerID:        "worker-1",
		WorkerRunID:     "run-done",
		ExecutionToken:  7,
		Status:          execution.NodeSucceeded,
		ResultCode:      0,
		ResultSummary:   "preserved-result",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(done) = (%v, %v)", ok, err)
	}
	cancelResp, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: doneNode.NodeExecutionID,
		RootExecutionId: doneRoot.RootExecutionID,
		FencingToken:    7,
		Reason:          "cancel finished",
	})
	if err != nil || cancelResp.GetStatus() != string(execution.NodeSucceeded) ||
		cancelResp.GetMessage() != "terminal_not_overwritten" {
		t.Fatalf("CancelExecution(Succeeded) = (%+v, %v)", cancelResp, err)
	}
	preserved, _ := repo.Get(ctx, doneNode.NodeExecutionID)
	if preserved.Status != execution.NodeSucceeded || preserved.ResultSummary != "preserved-result" ||
		preserved.CancelRequested {
		t.Fatalf("terminal overwritten by cancel: %+v", preserved)
	}

	// 2) Dispatched node: cancel before accept; subsequent gRPC RunTask returns cached terminal.
	cancelRoot, cancelNode := createWorkerTestDispatchedNode(t, "req-sched-cancel-dispatched", 7)
	cancelResp, err = ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: cancelNode.NodeExecutionID,
		RootExecutionId: cancelRoot.RootExecutionID,
		FencingToken:    7,
		Reason:          "cancel before accept",
	})
	if err != nil || cancelResp.GetStatus() != string(execution.NodeCanceled) ||
		cancelResp.GetMessage() != "canceled_before_accept" {
		t.Fatalf("CancelExecution(Dispatched) = (%+v, %v)", cancelResp, err)
	}
	stream := runTaskOnce(t, workerTaskReq(cancelRoot, cancelNode, 7))
	if final := stream.last(); final.GetPhase() != taskPhaseFinished ||
		final.GetStatus() != string(execution.NodeCanceled) ||
		final.GetMessage() != execution.ReasonCachedTerminal {
		t.Fatalf("RunTask after dispatch-cancel final = %+v", final)
	}
	if got := atomic.LoadInt32(&runnerCount); got != 0 {
		t.Fatalf("runner count after cached canceled = %d, want 0", got)
	}

	// 3) Token/identity rejection mapping on cancel.
	staleResp, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: cancelNode.NodeExecutionID,
		RootExecutionId: cancelRoot.RootExecutionID,
		FencingToken:    6,
	})
	if err != nil || staleResp.GetStatus() != "" || staleResp.GetMessage() != execution.ReasonStaleFencingToken {
		t.Fatalf("CancelExecution(stale) = (%+v, %v)", staleResp, err)
	}
	futureResp, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: cancelNode.NodeExecutionID,
		RootExecutionId: cancelRoot.RootExecutionID,
		FencingToken:    8,
	})
	if err != nil || futureResp.GetStatus() != "" || futureResp.GetMessage() != execution.ReasonTokenNotActive {
		t.Fatalf("CancelExecution(future) = (%+v, %v)", futureResp, err)
	}
	mismatchResp, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: cancelNode.NodeExecutionID,
		RootExecutionId: "R-wrong",
		FencingToken:    7,
	})
	if err != nil || mismatchResp.GetStatus() != "" || mismatchResp.GetMessage() != "node_identity_mismatch" {
		t.Fatalf("CancelExecution(identity mismatch) = (%+v, %v)", mismatchResp, err)
	}
	missingResp, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: "node-missing",
		RootExecutionId: cancelRoot.RootExecutionID,
		FencingToken:    7,
	})
	if err != nil || missingResp.GetStatus() != "" || missingResp.GetMessage() != "not_found" {
		t.Fatalf("CancelExecution(not found) = (%+v, %v)", missingResp, err)
	}
	if _, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CancelExecution(empty) error = %v, want InvalidArgument", err)
	}

	// 4) Running with no matching local instance: keep Running + cancel_requested=1, unconfirmed.
	remoteRoot, remoteNode := createWorkerTestDispatchedNode(t, "req-sched-cancel-remote", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(remoteRoot, remoteNode, 7, "worker-1", "run-remote")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(remote) = (%+v, %v)", d, err)
	}
	remoteResp, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: remoteNode.NodeExecutionID,
		RootExecutionId: remoteRoot.RootExecutionID,
		FencingToken:    7,
		Reason:          "cancel remote local absent",
	})
	if err != nil || remoteResp.GetStatus() != string(execution.NodeRunning) ||
		remoteResp.GetMessage() != "cancel_requested_unconfirmed" {
		t.Fatalf("CancelExecution(no local entry) = (%+v, %v)", remoteResp, err)
	}
	remoteAfter, _ := repo.Get(ctx, remoteNode.NodeExecutionID)
	if remoteAfter.Status != execution.NodeRunning || !remoteAfter.CancelRequested ||
		remoteAfter.CancelReason != "cancel remote local absent" || remoteAfter.CancelRequestedAt == 0 {
		t.Fatalf("remote cancel ledger = %+v", remoteAfter)
	}
	at := remoteAfter.CancelRequestedAt
	remoteResp2, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: remoteNode.NodeExecutionID,
		RootExecutionId: remoteRoot.RootExecutionID,
		FencingToken:    7,
		Reason:          "repeat",
	})
	remoteAfter2, _ := repo.Get(ctx, remoteNode.NodeExecutionID)
	if err != nil || remoteResp2.GetStatus() != string(execution.NodeRunning) ||
		remoteResp2.GetMessage() != "cancel_requested_unconfirmed" ||
		remoteAfter2.CancelRequestedAt != at || remoteAfter2.Status != execution.NodeRunning {
		t.Fatalf("repeat CancelExecution(no local) = (%+v, %v) node=%+v", remoteResp2, err, remoteAfter2)
	}

	// 5) Running with matching local instance: context cancel + actual termination + ledger confirmation.
	liveRoot, liveNode := createWorkerTestDispatchedNode(t, "req-sched-cancel-live", 7)
	started := make(chan struct{})
	var startOnce sync.Once
	withGetTaskRunner(t, func(*pb.TaskReq) (tasktype.TaskRuner, error) {
		return &testTaskRunner{run: func(ctx context.Context) io.ReadCloser {
			atomic.AddInt32(&runnerCount, 1)
			startOnce.Do(func() { close(started) })
			return &blockingReadCloser{ctx: ctx}
		}}, nil
	})
	liveStream := &testRunTaskStream{ctx: context.Background()}
	liveDone := make(chan error, 1)
	go func() {
		liveDone <- ts.RunTask(workerTaskReq(liveRoot, liveNode, 7), liveStream)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("live task runner did not start")
	}
	cancelCtx, cancelFunc := context.WithTimeout(ctx, 4*time.Second)
	liveResp, err := ts.CancelExecution(cancelCtx, &pb.CancelNodeReq{
		NodeExecutionId: liveNode.NodeExecutionID,
		RootExecutionId: liveRoot.RootExecutionID,
		FencingToken:    7,
		Reason:          "cancel live task",
	})
	cancelFunc()
	if err != nil || liveResp.GetStatus() != string(execution.NodeCanceled) ||
		liveResp.GetMessage() != "cancel_confirmed" {
		t.Fatalf("CancelExecution(live) = (%+v, %v)", liveResp, err)
	}
	select {
	case err := <-liveDone:
		if err != nil {
			t.Fatalf("live RunTask error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("live RunTask did not return after cancel confirmation")
	}
	if got := atomic.LoadInt32(&runnerCount); got != 1 {
		t.Fatalf("runner count = %d, want 1", got)
	}
	liveFinal := liveStream.last()
	if liveFinal.GetPhase() != taskPhaseFinished || liveFinal.GetStatus() != string(execution.NodeCanceled) ||
		liveFinal.GetMessage() != "canceled" {
		t.Fatalf("live RunTask final = %+v", liveFinal)
	}
	liveLedger, _ := repo.Get(ctx, liveNode.NodeExecutionID)
	if liveLedger.Status != execution.NodeCanceled || !liveLedger.CancelRequested ||
		liveLedger.FinishedAt == 0 {
		t.Fatalf("live ledger after cancel = %+v", liveLedger)
	}

	// 6) Local running entry bound to a different worker_run_id must not be canceled.
	staleRoot, staleNode := createWorkerTestDispatchedNode(t, "req-sched-cancel-local-stale", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(staleRoot, staleNode, 7, "worker-1", "run-new")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(local stale) = (%+v, %v)", d, err)
	}
	_, oldCancel := context.WithCancel(ctx)
	defer oldCancel()
	var oldCanceled int32
	oldEntry := &runningEntry{
		nodeExecutionID: staleNode.NodeExecutionID,
		rootExecutionID: staleRoot.RootExecutionID,
		taskID:          staleNode.TaskID,
		executionToken:  7,
		workerRunID:     "run-old",
		cancel: func() {
			atomic.AddInt32(&oldCanceled, 1)
			oldCancel()
		},
		done: make(chan struct{}),
	}
	cache := ensureRunningCache()
	if _, ok := cache.register(oldEntry); !ok {
		t.Fatal("register old entry failed")
	}
	defer cache.unregister(staleNode.NodeExecutionID, oldEntry)
	staleResp2, err := ts.CancelExecution(ctx, &pb.CancelNodeReq{
		NodeExecutionId: staleNode.NodeExecutionID,
		RootExecutionId: staleRoot.RootExecutionID,
		FencingToken:    7,
		Reason:          "must not cancel new instance",
	})
	if err != nil || staleResp2.GetStatus() != string(execution.NodeRunning) ||
		staleResp2.GetMessage() != "cancel_requested_unconfirmed" {
		t.Fatalf("CancelExecution(stale local entry) = (%+v, %v)", staleResp2, err)
	}
	if got := atomic.LoadInt32(&oldCanceled); got != 0 {
		t.Fatalf("stale worker_run_id entry was canceled %d times, want 0", got)
	}
	staleLedger, _ := repo.Get(ctx, staleNode.NodeExecutionID)
	if staleLedger.Status != execution.NodeRunning || !staleLedger.CancelRequested {
		t.Fatalf("stale local cancel ledger = %+v", staleLedger)
	}
}

func TestWorkerRestartRecoveryWithInitWorker(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	repo := execution.NewMySQLNodeExecutionRepo()
	ctx := context.Background()

	// Previous run (cfg-worker/run-old) accepted and still Running.
	oldRoot, oldNode := createWorkerTestDispatchedNode(t, "req-sched-restart-old", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(oldRoot, oldNode, 7, "cfg-worker", "run-old")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(old running) = (%+v, %v)", d, err)
	}
	// Previous run completed terminal Succeeded.
	doneRoot, doneNode := createWorkerTestDispatchedNode(t, "req-sched-restart-done", 7)
	if d, err := repo.AcceptNode(ctx, workerAcceptReq(doneRoot, doneNode, 7, "cfg-worker", "run-old")); err != nil ||
		d.Action != execution.AcceptExecute {
		t.Fatalf("AcceptNode(old done) = (%+v, %v)", d, err)
	}
	if ok, err := repo.FinishNode(ctx, execution.NodeFinishRequest{
		NodeExecutionID: doneNode.NodeExecutionID,
		RootExecutionID: doneRoot.RootExecutionID,
		WorkerID:        "cfg-worker",
		WorkerRunID:     "run-old",
		ExecutionToken:  7,
		Status:          execution.NodeSucceeded,
		ResultCode:      0,
		ResultSummary:   "cached-before-restart",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(done before restart) = (%v, %v)", ok, err)
	}
	// Dispatched but never accepted: new instance may accept it normally.
	dispatchedRoot, dispatchedNode := createWorkerTestDispatchedNode(t, "req-sched-restart-dispatched", 7)

	conf := fmt.Sprintf(`
[client]
port = 8088
workerid = "cfg-worker"
leasettl = "12s"

[client.db]
drivename = "mysql"
dsn = %q
maxidle = 2
maxconn = 10
maxquerytime = "5s"
`, dsn)
	loadCoreConfForTest(t, conf)
	withWorkerGlobalsReset(t)
	InitWorker()
	rt := getWorkerRuntime()
	if rt == nil {
		t.Fatal("InitWorker did not initialize worker runtime")
	}
	workerID, runID, ttl, allowLegacy, store, ready := rt.snapshot()
	if workerID != "cfg-worker" || runID == "" || runID == "run-old" || ttl != 12*time.Second ||
		allowLegacy || store == nil || !ready {
		t.Fatalf("runtime after InitWorker: id=%s run=%s ttl=%s legacy=%v storeNil=%v ready=%v",
			workerID, runID, ttl, allowLegacy, store == nil, ready)
	}

	oldAfter, _ := repo.Get(ctx, oldNode.NodeExecutionID)
	if oldAfter.Status != execution.NodeUnknown || oldAfter.LastError != "worker_restarted_or_lost" {
		t.Fatalf("old running node after restart = %+v", oldAfter)
	}
	doneAfter, _ := repo.Get(ctx, doneNode.NodeExecutionID)
	if doneAfter.Status != execution.NodeSucceeded || doneAfter.ResultSummary != "cached-before-restart" {
		t.Fatalf("terminal node mutated by restart = %+v", doneAfter)
	}
	dispatchedAfter, _ := repo.Get(ctx, dispatchedNode.NodeExecutionID)
	if dispatchedAfter.Status != execution.NodeDispatched {
		t.Fatalf("dispatched node mutated by restart = %+v", dispatchedAfter)
	}

	ts := &TaskService{}
	var runnerCount int32
	withGetTaskRunner(t, outputRunnerFactory(&runnerCount, "new-run\n    0"))

	// Repeated RPC for interrupted node -> Unknown, never re-execute.
	stream := &testRunTaskStream{ctx: ctx}
	if err := ts.RunTask(workerTaskReq(oldRoot, oldNode, 7), stream); err != nil {
		t.Fatalf("RunTask(restart unknown) error = %v", err)
	}
	if final := stream.last(); final.GetPhase() != taskPhaseFinished ||
		final.GetStatus() != string(execution.NodeUnknown) ||
		final.GetMessage() != execution.ReasonUnknown {
		t.Fatalf("restart unknown final = %+v", final)
	}
	// Repeated RPC for terminal node -> cached terminal, never re-execute.
	stream = &testRunTaskStream{ctx: ctx}
	if err := ts.RunTask(workerTaskReq(doneRoot, doneNode, 7), stream); err != nil {
		t.Fatalf("RunTask(restart cached) error = %v", err)
	}
	if final := stream.last(); final.GetPhase() != taskPhaseFinished ||
		final.GetStatus() != string(execution.NodeSucceeded) ||
		final.GetMessage() != execution.ReasonCachedTerminal ||
		!strings.Contains(string(final.GetResp()), "cached-before-restart") {
		t.Fatalf("restart cached final = %+v", final)
	}
	if got := atomic.LoadInt32(&runnerCount); got != 0 {
		t.Fatalf("runner count after unknown/cached replay = %d, want 0", got)
	}
	// Never-accepted Dispatched node is accepted by the new run and executed once.
	stream = &testRunTaskStream{ctx: ctx}
	if err := ts.RunTask(workerTaskReq(dispatchedRoot, dispatchedNode, 7), stream); err != nil {
		t.Fatalf("RunTask(dispatched after restart) error = %v", err)
	}
	if final := stream.last(); final.GetPhase() != taskPhaseFinished ||
		final.GetStatus() != string(execution.NodeSucceeded) ||
		final.GetExitCode() != 0 || final.GetWorkerRunId() != runID {
		t.Fatalf("dispatched after restart final = %+v", final)
	}
	if got := atomic.LoadInt32(&runnerCount); got != 1 {
		t.Fatalf("runner count after restart acceptance = %d, want 1", got)
	}
	dispatchedAfter, _ = repo.Get(ctx, dispatchedNode.NodeExecutionID)
	if dispatchedAfter.Status != execution.NodeSucceeded || dispatchedAfter.WorkerRunID != runID ||
		dispatchedAfter.ResultSummary != "new-run\n    0" {
		t.Fatalf("dispatched ledger after restart execution = %+v", dispatchedAfter)
	}
}

func TestWorkerInitFailClosedWithoutDB(t *testing.T) {
	withGetTaskRunner(t, outputRunnerFactory(nil, "ok\n    0"))

	// 1) No config at all: runtime exists but acceptance is not ready.
	withWorkerGlobalsReset(t)
	config.CoreConf = nil
	initWorkerExecution()
	rt := getWorkerRuntime()
	if rt == nil {
		t.Fatal("initWorkerExecution did not set runtime")
	}
	_, _, _, _, store, ready := rt.snapshot()
	if ready || store != nil {
		t.Fatalf("no-config runtime ready=%v storeNil=%v, want false/nil", ready, store == nil)
	}
	req := &pb.TaskReq{
		TaskId: "100", TaskType: 1, TaskData: []byte(`{}`),
		RootExecutionId: "R-x", NodeExecutionId: "N-x", NodePath: "p",
		SnapshotId: "S-x", ShardId: 1, FencingToken: 7, DispatchAttempt: 1,
	}
	stream := runTaskOnce(t, req)
	if final := stream.last(); final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != execution.ReasonExecutionStoreUnavailable {
		t.Fatalf("no-config reject final = %+v", final)
	}

	// 2) Config without client.db dsn: store exists but ready remains false (fail-closed).
	withWorkerGlobalsReset(t)
	loadCoreConfForTest(t, `
[client]
port = 8088
workerid = "worker-no-db"
leasettl = "15s"
`)
	initWorkerExecution()
	rt = getWorkerRuntime()
	workerID, _, ttl, _, store, ready := rt.snapshot()
	if workerID != "worker-no-db" || ttl != 15*time.Second || store == nil || ready {
		t.Fatalf("no-dsn runtime id=%s ttl=%s storeNil=%v ready=%v, want worker-no-db/15s/store/not-ready",
			workerID, ttl, store == nil, ready)
	}
	stream = runTaskOnce(t, req)
	if final := stream.last(); final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != execution.ReasonExecutionStoreUnavailable {
		t.Fatalf("no-dsn reject final = %+v", final)
	}
}

func TestWorkerLegacyPathExplicitOnly(t *testing.T) {
	withGetTaskRunner(t, outputRunnerFactory(nil, "legacy\n    0"))

	legacyReq := &pb.TaskReq{TaskId: "legacy-1", TaskType: 1, TaskData: []byte(`{}`)}

	// Default: unidentified request is rejected, never falls back implicitly.
	rt := &workerRuntime{
		workerID:    "worker-1",
		workerRunID: "run-legacy",
		leaseTTL:    30 * time.Second,
		allowLegacy: false,
	}
	withWorkerRuntime(t, rt)
	stream := runTaskOnce(t, legacyReq)
	if final := stream.last(); final.GetPhase() != taskPhaseRejected ||
		final.GetMessage() != "invalid_state" {
		t.Fatalf("default unidentified reject final = %+v", final)
	}

	// Explicit compatibility switch enables the old streaming path.
	rt.mu.Lock()
	rt.allowLegacy = true
	rt.mu.Unlock()
	stream = runTaskOnce(t, legacyReq)
	if len(stream.responses()) == 0 {
		t.Fatal("legacy path produced no responses")
	}
	if got := string(stream.concatenatedResp()); got != "legacy\n    0" {
		t.Fatalf("legacy concatenated output = %q, want %q", got, "legacy\n    0")
	}
	if got := ensureRunningCache().GetRunningTasks(); len(got) != 0 {
		t.Fatalf("running cache not cleared after legacy task: %v", got)
	}
	if rt := getWorkerRuntime(); rt == nil {
		t.Fatal("runtime unexpectedly nil")
	}
}
