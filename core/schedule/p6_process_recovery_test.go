package schedule

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
)

func p6CreateRootPolicy(t *testing.T, taskID string, planTime int64, policy execution.ConcurrencyPolicy) *execution.RootExecution {
	t.Helper()
	key, err := execution.BuildAutoRootKey(taskID, planTime)
	if err != nil {
		t.Fatalf("BuildAutoRootKey error = %v", err)
	}
	root, _, err := execution.NewRootCreator().CreateRootWithSnapshot(context.Background(), key, policy)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot(%s) error = %v", policy, err)
	}
	return root
}

func p6WaitNodeStatus(t *testing.T, nodeID string, want execution.NodeStatus, timeout time.Duration) execution.NodeExecution {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		node, err := execution.NewMySQLNodeExecutionRepo().Get(ctx, nodeID)
		cancel()
		if err == nil && node != nil && node.Status == want {
			return *node
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %s status not %s in %v; last=%+v err=%v", nodeID, want, timeout, node, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (f *fakeMasterWorker) runCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func (f *fakeMasterWorker) firstRunReq() *pb.TaskReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.reqs) == 0 {
		return nil
	}
	return f.reqs[0]
}

// p6BlockingAcceptWorker 让 Worker 只接受任务并进入 Running，然后阻塞 RunTask
// 响应，用于模拟 Master 在 RPC 进行中被强杀以及后续 Worker 崩溃/重启。
func p6BlockingAcceptWorker(fake *fakeMasterWorker) (accepted chan struct{}, block chan struct{}) {
	accepted = make(chan struct{}, 1)
	block = make(chan struct{})
	var once sync.Once
	fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
		_, err := workerAcceptAndFinish(req, "", 0, "")
		if err != nil {
			return nil, err
		}
		once.Do(func() { close(accepted) })
		<-block
		return nil, fmt.Errorf("p6 worker stream interrupted")
	}
	return accepted, block
}

// TestP6MasterProcessRestartRecoveryStages 在真实 MySQL + 真实 etcd 上验证独立
// Master 进程在 Pending/Dispatched/Running/Unknown/Queued 阶段被强杀后，由新
// 独立 Master 进程重新获取 Ownership 并恢复扫描收敛；旧 Token 不会被使用，
// Running/Unknown 节点不会被重复执行。每个阶段使用独立任务，避免跨阶段 Root
// 干扰排队语义。
func TestP6MasterProcessRestartRecoveryStages(t *testing.T) {
	etcdEndpoints := os.Getenv("CROCODILE_TEST_ETCD_ENDPOINTS")
	if etcdEndpoints == "" {
		t.Skip("CROCODILE_TEST_ETCD_ENDPOINTS is not set; skipping real etcd Master process recovery test")
	}
	etcdEndpoint := strings.Split(etcdEndpoints, ",")[0]
	dsn := setupWorkerTestDB(t)
	p5CreateMasterLogTable(t)
	keyPrefix := fmt.Sprintf("/crocodile-p6-restart-%d", time.Now().UnixNano())
	const masterNodeID = "p6-restart-master"
	ctx := context.Background()
	repo := execution.NewMySQLNodeExecutionRepo()

	startOwned := func(t *testing.T, taskID, instance string, minToken uint64) (*p6MasterProc, uint64, int) {
		t.Helper()
		shard := execution.ShardOfTask(taskID)
		proc := startP6MasterProc(t, dsn, etcdEndpoint, keyPrefix, masterNodeID, instance, taskID)
		proc.waitForPrefix("P6 STARTED", 10*time.Second)
		token, _ := waitP6StableOwner(t, proc, shard, instance, 30*time.Second)
		if token <= minToken {
			t.Fatalf("new owner %s token %d <= previous token %d", instance, token, minToken)
		}
		return proc, token, shard
	}
	recoverOnce := func(t *testing.T, proc *p6MasterProc, workerAddr string) {
		t.Helper()
		proc.send("RECOVER " + workerAddr)
		proc.waitForPrefix("P6 RECOVER_DONE", 30*time.Second)
	}

	t.Run("pending_master_killed_before_dispatch", func(t *testing.T) {
		const taskID = "301"
		p6InsertTaskByID(t, taskID)
		workerAddr, _ := startP6FakeWorker(t)
		proc1, token1, _ := startOwned(t, taskID, "inst-pending-1", 0)
		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		if node.Status != execution.NodePending {
			t.Fatalf("node before kill = %s, want Pending", node.Status)
		}
		proc1.kill()

		proc2, token2, shard := startOwned(t, taskID, "inst-pending-2", token1)
		recoverOnce(t, proc2, workerAddr)
		p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeSucceeded || finalNode.ExecutionToken != token2 || finalNode.DispatchAttempt != 1 {
			t.Fatalf("pending recovered node = %+v, want token=%d attempt=1", finalNode, token2)
		}
		fence := p6FenceSnapshot(t, shard)
		if fence.OwnerInstance != "inst-pending-2" || fence.CurrentToken != token2 {
			t.Fatalf("fence after pending recovery = %+v", fence)
		}
		proc2.gracefulExit(5 * time.Second)
	})

	t.Run("dispatched_master_killed_then_safe_reconcile", func(t *testing.T) {
		const taskID = "302"
		p6InsertTaskByID(t, taskID)
		workerAddr, fake := startP6FakeWorker(t)
		proc1, token1, _ := startOwned(t, taskID, "inst-dispatched-1", 0)
		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		ok, err := repo.DispatchNode(ctx, node.NodeExecutionID, token1, masterNodeID, "worker-1")
		if err != nil || !ok {
			t.Fatalf("DispatchNode(dispatched stage) = (%v, %v)", ok, err)
		}
		staged := p6RootNode(t, root.RootExecutionID)
		if staged.Status != execution.NodeDispatched || staged.ExecutionToken != token1 {
			t.Fatalf("staged dispatched node = %+v", staged)
		}
		proc1.kill()

		proc2, token2, _ := startOwned(t, taskID, "inst-dispatched-2", token1)
		recoverOnce(t, proc2, workerAddr)
		p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeSucceeded {
			t.Fatalf("dispatched recovered node status = %s", finalNode.Status)
		}
		if finalNode.ExecutionToken != token2 {
			t.Fatalf("dispatched recovered token = %d, want new token %d", finalNode.ExecutionToken, token2)
		}
		if finalNode.DispatchAttempt != 2 {
			t.Fatalf("dispatched recovered dispatch_attempt = %d, want 2 (safe redispatch binding new token)", finalNode.DispatchAttempt)
		}
		if fake.runCallCount() != 1 {
			t.Fatalf("RunTask calls after dispatched recovery = %d, want 1", fake.runCallCount())
		}
		if req := fake.firstRunReq(); req == nil || req.GetFencingToken() != token2 {
			t.Fatalf("RunTask identity = %+v, want fencing token %d", req, token2)
		}
		proc2.gracefulExit(5 * time.Second)
	})

	t.Run("running_master_killed_node_finishes_after_restart_without_reexecution", func(t *testing.T) {
		const taskID = "303"
		p6InsertTaskByID(t, taskID)
		workerAddr, fake := startP6FakeWorker(t)
		accepted, block := p6BlockingAcceptWorker(fake)
		proc1, token1, _ := startOwned(t, taskID, "inst-running-1", 0)
		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		proc1.send(fmt.Sprintf("RUN_ROOT %s %s", root.RootExecutionID, workerAddr))
		proc1.waitForPrefix("P6 RUN_STARTED", 10*time.Second)
		select {
		case <-accepted:
		case <-time.After(10 * time.Second):
			t.Fatalf("worker did not accept running-stage node; stderr=%s", proc1.stderr.String())
		}
		running := p6WaitNodeStatus(t, node.NodeExecutionID, execution.NodeRunning, 5*time.Second)
		if running.ExecutionToken != token1 {
			t.Fatalf("running node token = %d, want %d", running.ExecutionToken, token1)
		}
		proc1.kill()
		close(block)
		time.Sleep(150 * time.Millisecond)

		proc2, token2, shard := startOwned(t, taskID, "inst-running-2", token1)
		proc2.send("RECOVER " + workerAddr)
		// Worker 已成功 Accept 并在 Master 重启后完成；Master 只能等待并用持久化终态聚合。
		ok, err := repo.FinishNode(ctx, execution.NodeFinishRequest{
			NodeExecutionID: running.NodeExecutionID,
			RootExecutionID: running.RootExecutionID,
			WorkerID:        running.WorkerID,
			WorkerRunID:     running.WorkerRunID,
			ExecutionToken:  running.ExecutionToken,
			Status:          execution.NodeSucceeded,
			ResultSummary:   "finished-after-master-restart",
		})
		if err != nil || !ok {
			t.Fatalf("FinishNode(after master restart) = (%v, %v)", ok, err)
		}
		proc2.waitForPrefix("P6 RECOVER_DONE", 30*time.Second)
		p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeSucceeded || finalNode.ExecutionToken != token1 {
			t.Fatalf("running recovered node = %+v, want Succeeded preserving worker token %d", finalNode, token1)
		}
		if fake.runCallCount() != 1 {
			t.Fatalf("RunTask calls after running recovery = %d, want 1 (no re-execution)", fake.runCallCount())
		}
		fence := p6FenceSnapshot(t, shard)
		if fence.OwnerInstance != "inst-running-2" || fence.CurrentToken != token2 {
			t.Fatalf("fence after running recovery = %+v", fence)
		}
		proc2.gracefulExit(5 * time.Second)
	})

	t.Run("unknown_master_killed_never_redispatch_or_failed", func(t *testing.T) {
		const taskID = "304"
		p6InsertTaskByID(t, taskID)
		workerAddr, fake := startP6FakeWorker(t)
		accepted, block := p6BlockingAcceptWorker(fake)
		proc1, token1, _ := startOwned(t, taskID, "inst-unknown-1", 0)
		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		proc1.send(fmt.Sprintf("RUN_ROOT %s %s", root.RootExecutionID, workerAddr))
		proc1.waitForPrefix("P6 RUN_STARTED", 10*time.Second)
		select {
		case <-accepted:
		case <-time.After(10 * time.Second):
			t.Fatalf("worker did not accept unknown-stage node")
		}
		if _, err := repo.MarkWorkerInterrupted(ctx, "worker-1", "p6-new-worker-run"); err != nil {
			t.Fatalf("MarkWorkerInterrupted error = %v", err)
		}
		unknown := p6WaitNodeStatus(t, node.NodeExecutionID, execution.NodeUnknown, 5*time.Second)
		proc1.kill()
		close(block)
		time.Sleep(150 * time.Millisecond)

		proc2, token2, shard := startOwned(t, taskID, "inst-unknown-2", token1)
		recoverOnce(t, proc2, workerAddr)
		finalRoot := p6WaitRootStatus(t, root.RootExecutionID, execution.RootUnknown, 10*time.Second)
		if finalRoot.Status != execution.RootUnknown {
			t.Fatalf("root after unknown recovery = %s, want Unknown", finalRoot.Status)
		}
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeUnknown || finalNode.ExecutionToken != unknown.ExecutionToken {
			t.Fatalf("unknown recovered node = %+v, want Unknown preserving token %d", finalNode, unknown.ExecutionToken)
		}
		if fake.runCallCount() != 1 {
			t.Fatalf("RunTask calls after unknown recovery = %d, want 1 (never redispatch Unknown)", fake.runCallCount())
		}
		fence := p6FenceSnapshot(t, shard)
		if fence.OwnerInstance != "inst-unknown-2" || fence.CurrentToken != token2 {
			t.Fatalf("fence after unknown recovery = %+v", fence)
		}
		proc2.gracefulExit(5 * time.Second)
	})

	t.Run("queued_master_killed_then_promote_and_recover", func(t *testing.T) {
		const taskID = "305"
		p6InsertTaskByID(t, taskID)
		workerAddr, fake := startP6FakeWorker(t)
		proc1, token1, _ := startOwned(t, taskID, "inst-queued-1", 0)
		blocker := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		queued := p6CreateRootPolicy(t, taskID, time.Now().UnixNano()+1, execution.PolicyQueue)
		if queued.Status != execution.RootQueued {
			t.Fatalf("second root status = %s, want Queued", queued.Status)
		}
		queuedNodes, err := repo.ListByRoot(ctx, queued.RootExecutionID)
		if err != nil || len(queuedNodes) != 0 {
			t.Fatalf("queued nodes = (%d, %v), want 0", len(queuedNodes), err)
		}
		if blocker.Status != execution.RootPending {
			t.Fatalf("blocker root status = %s, want Pending", blocker.Status)
		}
		proc1.kill()

		proc2, token2, shard := startOwned(t, taskID, "inst-queued-2", token1)
		// 第一轮恢复 Blocker；Queued Root 在活动 Root 完成前不得晋升。
		recoverOnce(t, proc2, workerAddr)
		p6WaitRootStatus(t, blocker.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		// 再执行恢复扫描处理 Queued Root（若首轮已晋升执行则幂等收敛）。
		recoverOnce(t, proc2, workerAddr)
		p6WaitRootStatus(t, queued.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		blockerNode := p6RootNode(t, blocker.RootExecutionID)
		queuedNode := p6RootNode(t, queued.RootExecutionID)
		if blockerNode.Status != execution.NodeSucceeded || queuedNode.Status != execution.NodeSucceeded {
			t.Fatalf("recovered nodes blocker=%s queued=%s", blockerNode.Status, queuedNode.Status)
		}
		if blockerNode.ExecutionToken != token2 || queuedNode.ExecutionToken != token2 {
			t.Fatalf("recovered tokens blocker=%d queued=%d want new token %d",
				blockerNode.ExecutionToken, queuedNode.ExecutionToken, token2)
		}
		if fake.runCallCount() != 2 {
			t.Fatalf("RunTask calls after queued recovery = %d, want 2 (one per root)", fake.runCallCount())
		}
		fence := p6FenceSnapshot(t, shard)
		if fence.OwnerInstance != "inst-queued-2" || fence.CurrentToken != token2 {
			t.Fatalf("fence after queued recovery = %+v", fence)
		}
		proc2.gracefulExit(5 * time.Second)
	})
}
