package schedule

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	commonlog "github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/tasktype"
	"google.golang.org/grpc"
)

// TestP6HelperWorkerProcess 是独立 Worker 子进程入口；普通测试运行会跳过。
func TestP6HelperWorkerProcess(t *testing.T) {
	if os.Getenv("CROCODILE_P6_HELPER_MODE") != "worker" {
		t.Skip("P6 worker helper process only")
	}
	runP6WorkerHelperProcess(t)
}

func runP6WorkerHelperProcess(t *testing.T) {
	dsn := os.Getenv("CROCODILE_P6_DSN")
	workerID := os.Getenv("CROCODILE_P6_WORKER_ID")
	spoolDir := os.Getenv("CROCODILE_P6_SPOOL_DIR")
	runnerMode := os.Getenv("CROCODILE_P6_RUNNER_MODE")
	if dsn == "" || workerID == "" || spoolDir == "" {
		t.Fatalf("missing P6 worker helper env")
	}
	if err := commonlog.InitLog(commonlog.Level("error")); err != nil {
		t.Fatalf("InitLog error = %v", err)
	}
	loadCoreConfForTest(t, reviewClientConfig(workerID, dsn, spoolDir))

	releaseRunner := make(chan struct{})
	blockForever := make(chan struct{})
	var runnerCalls int32
	getTaskRunner = func(req *pb.TaskReq) (tasktype.TaskRuner, error) {
		atomic.AddInt32(&runnerCalls, 1)
		fmt.Println("P6 WORKER_RUNNER_CALLED")
		return &testTaskRunner{run: func(ctx context.Context) io.ReadCloser {
			switch runnerMode {
			case "block":
				<-blockForever
				return io.NopCloser(strings.NewReader(""))
			case "controlled":
				<-releaseRunner
				return io.NopCloser(strings.NewReader("spool-result\n    0"))
			default:
				return io.NopCloser(strings.NewReader("worker-result\n    0"))
			}
		}}, nil
	}
	InitWorker()
	rt := getWorkerRuntime()
	if rt == nil {
		t.Fatalf("InitWorker did not set runtime")
	}
	_, runID, _, _, _, ready := rt.snapshot()
	if !ready {
		t.Fatalf("worker runtime not ready after InitWorker (db check failed)")
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("worker net.Listen error = %v", err)
	}
	gs := grpc.NewServer()
	pb.RegisterTaskServer(gs, &TaskService{})
	go func() { _ = gs.Serve(lis) }()
	addr := lis.Addr().String()
	fmt.Printf("P6 WORKER_READY addr=%s run_id=%s worker_id=%s\n", addr, runID, workerID)

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 4096), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case line == "RELEASE_RUNNER":
			select {
			case <-releaseRunner:
			default:
				close(releaseRunner)
			}
			fmt.Println("P6 WORKER_RUNNER_RELEASED")
		case line == "STATUS":
			_, curRunID, _, _, _, curReady := rt.snapshot()
			fmt.Printf("P6 WORKER_STATUS run_id=%s runner_calls=%d ready=%v\n",
				curRunID, atomic.LoadInt32(&runnerCalls), curReady)
		case line == "STOP" || line == "EXIT":
			gs.GracefulStop()
			fmt.Println("P6 WORKER_BYE")
			return
		}
	}
	gs.Stop()
}

func p6ParseWorkerReady(t *testing.T, line string) (addr, runID string) {
	t.Helper()
	for _, f := range strings.Fields(line) {
		switch {
		case strings.HasPrefix(f, "addr="):
			addr = strings.TrimPrefix(f, "addr=")
		case strings.HasPrefix(f, "run_id="):
			runID = strings.TrimPrefix(f, "run_id=")
		}
	}
	if addr == "" || runID == "" {
		t.Fatalf("bad worker ready line %q", line)
	}
	return addr, runID
}

func p6ParseWorkerStatusCalls(t *testing.T, line string) int {
	t.Helper()
	for _, f := range strings.Fields(line) {
		if strings.HasPrefix(f, "runner_calls=") {
			v, err := strconv.Atoi(strings.TrimPrefix(f, "runner_calls="))
			if err != nil {
				t.Fatalf("parse runner_calls from %q error = %v", line, err)
			}
			return v
		}
	}
	t.Fatalf("no runner_calls field in %q", line)
	return 0
}

func startP6WorkerProc(t *testing.T, dsn, workerID, spoolDir, runnerMode string) *p6MasterProc {
	t.Helper()
	return startP6CustomProc(t, "^TestP6HelperWorkerProcess$", []string{
		"CROCODILE_P6_HELPER_MODE=worker",
		"CROCODILE_P6_DSN=" + dsn,
		"CROCODILE_P6_WORKER_ID=" + workerID,
		"CROCODILE_P6_SPOOL_DIR=" + spoolDir,
		"CROCODILE_P6_RUNNER_MODE=" + runnerMode,
	})
}

func p6WorkerStatusLine(t *testing.T, proc *p6MasterProc) string {
	t.Helper()
	proc.send("STATUS")
	return proc.waitForPrefix("P6 WORKER_STATUS", 5*time.Second)
}

func p6RewriteMySQLDSNToProxy(t *testing.T, dsn string, proxyAddr string) string {
	t.Helper()
	cfg, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("mysql.ParseDSN(%q) error = %v", dsn, err)
	}
	cfg.Net = "tcp"
	cfg.Addr = proxyAddr
	return cfg.FormatDSN()
}

func p6ProxyMySQL(t *testing.T) *faultProxy {
	t.Helper()
	baseDSN := os.Getenv("CROCODILE_TEST_MYSQL_DSN")
	cfg, err := mysqldriver.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("parse base mysql dsn error = %v", err)
	}
	return startFaultProxy(t, cfg.Addr)
}

func p6WaitSpoolFiles(t *testing.T, dir string, minCount int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		entries, err := os.ReadDir(dir)
		if err == nil {
			var names []string
			for _, e := range entries {
				if !e.IsDir() && strings.HasSuffix(e.Name(), resultSpoolFileExt) {
					names = append(names, e.Name())
				}
			}
			if len(names) >= minCount {
				return names
			}
		}
		if time.Now().After(deadline) {
			entries, _ := os.ReadDir(dir)
			t.Fatalf("spool dir %s did not reach %d files in %v; entries=%v", dir, minCount, timeout, entries)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestP6WorkerProcessKillRestartAndSpoolRecovery 使用真正独立的 Worker OS 进程
// 验证：异常强制终止后重启启动扫描把旧 Running 标记 Unknown 且不重复执行；
// MySQL 暂时不可写时 FinishNode 失败进入本地 Spool，重启后仅重放 FinishNode
// 不重新执行任务；损坏 Spool 文件不被静默删除；正常关闭保持终态一致。
func TestP6WorkerProcessKillRestartAndSpoolRecovery(t *testing.T) {
	etcdEndpoints := os.Getenv("CROCODILE_TEST_ETCD_ENDPOINTS")
	if etcdEndpoints == "" {
		t.Skip("CROCODILE_TEST_ETCD_ENDPOINTS is not set; skipping real etcd Worker process recovery test")
	}
	etcdEndpoint := strings.Split(etcdEndpoints, ",")[0]
	dsn := setupWorkerTestDB(t)
	p5CreateMasterLogTable(t)
	keyPrefix := fmt.Sprintf("/crocodile-p6-worker-%d", time.Now().UnixNano())
	const masterNodeID = "p6-worker-test-master"
	ctx := context.Background()
	repo := execution.NewMySQLNodeExecutionRepo()

	startMasterOwned := func(t *testing.T, taskID, instance string, minToken uint64) (*p6MasterProc, uint64, int) {
		t.Helper()
		shard := execution.ShardOfTask(taskID)
		proc := startP6MasterProc(t, dsn, etcdEndpoint, keyPrefix, masterNodeID, instance, taskID)
		proc.waitForPrefix("P6 STARTED", 10*time.Second)
		token, _ := waitP6StableOwner(t, proc, shard, instance, 30*time.Second)
		if token <= minToken {
			t.Fatalf("new owner %s token %d <= previous %d", instance, token, minToken)
		}
		return proc, token, shard
	}

	t.Run("worker_hard_killed_running_restart_marks_unknown_no_reexecute", func(t *testing.T) {
		const taskID = "306"
		p6InsertTaskByID(t, taskID)
		workerID := "p6-proc-block-worker"
		spoolDir := t.TempDir()
		worker1 := startP6WorkerProc(t, dsn, workerID, spoolDir, "block")
		ready1 := worker1.waitForPrefix("P6 WORKER_READY", 15*time.Second)
		workerAddr, oldRunID := p6ParseWorkerReady(t, ready1)

		master1, token1, shard := startMasterOwned(t, taskID, "inst-wk-m1", 0)
		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		master1.send(fmt.Sprintf("RUN_ROOT %s %s", root.RootExecutionID, workerAddr))
		master1.waitForPrefix("P6 RUN_STARTED", 10*time.Second)
		worker1.waitForPrefix("P6 WORKER_RUNNER_CALLED", 10*time.Second)
		running := p6WaitNodeStatus(t, node.NodeExecutionID, execution.NodeRunning, 10*time.Second)
		if running.ExecutionToken != token1 || running.WorkerID != workerID || running.WorkerRunID != oldRunID {
			t.Fatalf("running node before worker kill = %+v, want token=%d worker=%s run=%s",
				running, token1, workerID, oldRunID)
		}

		// 强制终止 Worker 进程（异常退出，不执行优雅关闭）。
		worker1.kill()
		master1.kill()
		time.Sleep(200 * time.Millisecond)
		stillRunning, err := repo.Get(ctx, node.NodeExecutionID)
		if err != nil || stillRunning.Status != execution.NodeRunning {
			t.Fatalf("node after worker kill = %+v err=%v, want Running until restart recovery", stillRunning, err)
		}

		// 重启独立 Worker 进程：同一 worker_id + spool 目录，启动扫描应识别旧 Run 并置 Unknown。
		worker2 := startP6WorkerProc(t, dsn, workerID, spoolDir, "block")
		ready2 := worker2.waitForPrefix("P6 WORKER_READY", 15*time.Second)
		_, newRunID := p6ParseWorkerReady(t, ready2)
		if newRunID == oldRunID {
			t.Fatalf("restarted worker reused old run id %s", newRunID)
		}
		unknown := p6WaitNodeStatus(t, node.NodeExecutionID, execution.NodeUnknown, 10*time.Second)
		if unknown.ExecutionToken != token1 || unknown.DispatchAttempt != running.DispatchAttempt {
			t.Fatalf("old Running node after worker restart = %+v, want Unknown preserving token/attempt", unknown)
		}
		if unknown.WorkerRunID != oldRunID {
			t.Fatalf("old worker run id changed after restart: %s, want %s", unknown.WorkerRunID, oldRunID)
		}

		// 新 Master 接管后恢复扫描：Unknown 不能被重派，Root 聚合为 Unknown。
		master2, token2, _ := startMasterOwned(t, taskID, "inst-wk-m2", token1)
		master2.send("RECOVER " + workerAddr)
		master2.waitForPrefix("P6 RECOVER_DONE", 15*time.Second)
		finalRoot := p6WaitRootStatus(t, root.RootExecutionID, execution.RootUnknown, 10*time.Second)
		if finalRoot.Status != execution.RootUnknown {
			t.Fatalf("root after worker restart recovery = %s, want Unknown", finalRoot.Status)
		}
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeUnknown || finalNode.ExecutionToken != token1 {
			t.Fatalf("final node after worker restart recovery = %+v, want Unknown token %d", finalNode, token1)
		}
		if fence := p6FenceSnapshot(t, shard); fence.CurrentToken != token2 {
			t.Fatalf("fence after worker restart recovery = %+v, want token %d", fence, token2)
		}
		// 新 Worker 进程未被重新执行任务。
		status2 := p6WorkerStatusLine(t, worker2)
		if calls := p6ParseWorkerStatusCalls(t, status2); calls != 0 {
			t.Fatalf("restarted worker executed task again: %s", status2)
		}
		if worker2.hasPrefix("P6 WORKER_RUNNER_CALLED") {
			t.Fatalf("restarted worker emitted runner-called line")
		}
		worker2.gracefulExit(5 * time.Second)
		master2.gracefulExit(5 * time.Second)
	})

	t.Run("worker_mysql_outage_spool_saved_and_replayed_after_restart", func(t *testing.T) {
		const taskID = "307"
		p6InsertTaskByID(t, taskID)
		workerID := "p6-proc-spool-worker"
		spoolDir := filepath.Join(t.TempDir(), "durable-results")
		if err := os.MkdirAll(spoolDir, 0o755); err != nil {
			t.Fatalf("MkdirAll spool dir error = %v", err)
		}
		dbProxy := p6ProxyMySQL(t)
		proxiedDSN := p6RewriteMySQLDSNToProxy(t, dsn, dbProxy.Addr())

		worker1 := startP6WorkerProc(t, proxiedDSN, workerID, spoolDir, "controlled")
		ready1 := worker1.waitForPrefix("P6 WORKER_READY", 20*time.Second)
		workerAddr, oldRunID := p6ParseWorkerReady(t, ready1)

		master1, token1, _ := startMasterOwned(t, taskID, "inst-spool-m1", 0)
		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		master1.send(fmt.Sprintf("RUN_ROOT %s %s", root.RootExecutionID, workerAddr))
		master1.waitForPrefix("P6 RUN_STARTED", 10*time.Second)
		worker1.waitForPrefix("P6 WORKER_RUNNER_CALLED", 10*time.Second)
		running := p6WaitNodeStatus(t, node.NodeExecutionID, execution.NodeRunning, 10*time.Second)
		if running.WorkerRunID != oldRunID {
			t.Fatalf("running node worker run = %s, want %s", running.WorkerRunID, oldRunID)
		}

		// Worker 与 MySQL 暂时断连：FinishNode 提交失败，结果必须写入本地 Spool。
		dbProxy.SetMode(proxyCut)
		time.Sleep(150 * time.Millisecond)
		worker1.send("RELEASE_RUNNER")
		worker1.waitForPrefix("P6 WORKER_RUNNER_RELEASED", 5*time.Second)
		spoolFiles := p6WaitSpoolFiles(t, spoolDir, 1, 10*time.Second)
		if len(spoolFiles) == 0 {
			t.Fatalf("no spool file created")
		}
		// Worker 在 MySQL 不可用期间仍不可提交；强制终止 Worker 与 Master。
		worker1.kill()
		master1.kill()
		time.Sleep(150 * time.Millisecond)
		dbProxy.SetMode(proxyPass)
		time.Sleep(250 * time.Millisecond)

		// 重启独立 Worker 进程（同 worker_id + 同 Spool 目录），启动扫描应恢复并仅重放 FinishNode。
		worker2 := startP6WorkerProc(t, proxiedDSN, workerID, spoolDir, "controlled")
		ready2 := worker2.waitForPrefix("P6 WORKER_READY", 20*time.Second)
		workerAddr2, _ := p6ParseWorkerReady(t, ready2)
		recovered := p6WaitNodeStatus(t, node.NodeExecutionID, execution.NodeSucceeded, 15*time.Second)
		if recovered.ResultSummary != "spool-result\n    0" || recovered.ResultCode != 0 {
			t.Fatalf("spool recovered node result = %+v", recovered)
		}
		if recovered.WorkerRunID != oldRunID || recovered.WorkerID != workerID || recovered.ExecutionToken != token1 {
			t.Fatalf("spool recovered identity = %+v, want worker=%s oldRun=%s token=%d",
				recovered, workerID, oldRunID, token1)
		}
		if recovered.DispatchAttempt != 1 {
			t.Fatalf("spool recovered dispatch attempt = %d, want 1", recovered.DispatchAttempt)
		}
		// 新 Master 接管后做一次恢复扫描，用已持久化终态聚合 Root，不得重派已终态节点。
		master2, token2, _ := startMasterOwned(t, taskID, "inst-spool-m2", token1)
		master2.send("RECOVER " + workerAddr2)
		master2.waitForPrefix("P6 RECOVER_DONE", 15*time.Second)
		_ = p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 10*time.Second)
		if fence := p6FenceSnapshot(t, execution.ShardOfTask(taskID)); fence.CurrentToken != token2 {
			t.Fatalf("fence after spool recovery = %+v, want token %d", fence, token2)
		}
		afterRecover := p6RootNode(t, root.RootExecutionID)
		if afterRecover.Status != execution.NodeSucceeded || afterRecover.DispatchAttempt != 1 ||
			afterRecover.ExecutionToken != token1 || afterRecover.ResultSummary != "spool-result\n    0" {
			t.Fatalf("node changed after spool recovery reconcile: %+v", afterRecover)
		}
		status2 := p6WorkerStatusLine(t, worker2)
		if calls := p6ParseWorkerStatusCalls(t, status2); calls != 0 {
			t.Fatalf("restarted worker re-executed task during spool replay: %s", status2)
		}
		if worker2.hasPrefix("P6 WORKER_RUNNER_CALLED") {
			t.Fatalf("restarted worker emitted runner-called line during spool replay")
		}
		spool := newResultSpool(spoolDir)
		records, diags := spool.loadAll()
		if len(records) != 0 || len(diags) != 0 {
			t.Fatalf("spool after process restart replay = records %d diags %v, want empty", len(records), len(diags))
		}
		worker2.gracefulExit(5 * time.Second)
		master2.gracefulExit(5 * time.Second)
	})

	t.Run("worker_normal_graceful_shutdown_keeps_terminal_state", func(t *testing.T) {
		const taskID = "308"
		p6InsertTaskByID(t, taskID)
		worker := startP6WorkerProc(t, dsn, "p6-proc-normal-worker", t.TempDir(), "finish")
		ready := worker.waitForPrefix("P6 WORKER_READY", 15*time.Second)
		workerAddr, runID := p6ParseWorkerReady(t, ready)
		master, token, _ := startMasterOwned(t, taskID, "inst-normal-m1", 0)
		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		master.send(fmt.Sprintf("RUN_ROOT %s %s", root.RootExecutionID, workerAddr))
		master.waitForPrefix("P6 RUN_STARTED", 10*time.Second)
		p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		node := p6RootNode(t, root.RootExecutionID)
		if node.Status != execution.NodeSucceeded || node.ExecutionToken != token || node.WorkerRunID != runID {
			t.Fatalf("normal worker result node = %+v, want Succeeded token=%d run=%s", node, token, runID)
		}
		// 正常关闭 Worker 进程，不应破坏已提交终态。
		worker.gracefulExit(5 * time.Second)
		after := p6RootNode(t, root.RootExecutionID)
		if after.Status != execution.NodeSucceeded || after.ExecutionToken != token {
			t.Fatalf("terminal node changed after graceful worker shutdown: %+v", after)
		}
		master.gracefulExit(5 * time.Second)
	})

	t.Run("worker_corrupt_spool_file_preserved_across_process_start", func(t *testing.T) {
		spoolDir := filepath.Join(t.TempDir(), "corrupt-results")
		if err := os.MkdirAll(spoolDir, 0o755); err != nil {
			t.Fatalf("MkdirAll spool dir error = %v", err)
		}
		corruptPath := filepath.Join(spoolDir, "corrupt-proc.json")
		if err := os.WriteFile(corruptPath, []byte("{this-is-not-json"), 0o600); err != nil {
			t.Fatalf("write corrupt spool file error = %v", err)
		}
		worker := startP6WorkerProc(t, dsn, "p6-proc-corrupt-worker", spoolDir, "finish")
		worker.waitForPrefix("P6 WORKER_READY", 15*time.Second)
		status := p6WorkerStatusLine(t, worker)
		if !strings.Contains(status, "ready=true") || p6ParseWorkerStatusCalls(t, status) != 0 {
			t.Fatalf("worker status with corrupt spool = %q", status)
		}
		content, err := os.ReadFile(corruptPath)
		if err != nil {
			t.Fatalf("corrupt spool file was removed or unreadable after restart: %v", err)
		}
		if string(content) != "{this-is-not-json" {
			t.Fatalf("corrupt spool file content changed: %q", string(content))
		}
		worker.gracefulExit(5 * time.Second)
	})
}
