package schedule

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"google.golang.org/grpc"
)

func p6RetryKey(t *testing.T, trigger execution.TriggerType, body string) execution.RootKey {
	t.Helper()
	req, err := execution.ParseAPIRequestRaw([]byte(body), trigger)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw error = %v", err)
	}
	key, err := execution.BuildAPIRequestKey(req)
	if err != nil {
		t.Fatalf("BuildAPIRequestKey error = %v", err)
	}
	return key
}

// TestP6FaultConsistencyRealMySQL 在真实 MySQL 上验证多种故障交错下的核心不变量：
// 旧/新 Fencing Token 并发操作、终态不可覆盖、Unknown 不等同 Failed、Query NotFound
// 不触发重派、Unknown 后 Retry 创建、Finish 响应丢失后的幂等重试，以及真实 MySQL
// 短暂不可用后恢复扫描收敛。
func TestP6FaultConsistencyRealMySQL(t *testing.T) {
	dsn := setupWorkerTestDB(t)
	p5CreateMasterLogTable(t)
	p6SetupSingleNodeTask(t, 30)
	ctx := context.Background()
	shard := execution.ShardOfTask("300")
	nodesRepo := execution.NewMySQLNodeExecutionRepo()
	fenceRepo := execution.NewMySQLShardFenceRepo()
	oldCron2 := Cron2
	Cron2 = nil
	t.Cleanup(func() { Cron2 = oldCron2 })

	t.Run("old_new_token_concurrent_and_terminal_immutable", func(t *testing.T) {
		ok, err := fenceRepo.Activate(ctx, shard, 31, "new-master-node", "new-master-inst")
		if err != nil || !ok {
			t.Fatalf("activate token 31 = (%v, %v)", ok, err)
		}
		const rootCount = 4
		roots := make([]*execution.RootExecution, 0, rootCount)
		nodes := make([]execution.NodeExecution, 0, rootCount)
		for i := 0; i < rootCount; i++ {
			root := p6CreateAllowRoot(t, "300", time.Now().UnixNano()+int64(i))
			nodes = append(nodes, p6RootNode(t, root.RootExecutionID))
			roots = append(roots, root)
		}
		start := make(chan struct{})
		var oldSuccess, oldStale, newSuccess, newFailed int32
		var wg sync.WaitGroup
		for i := range nodes {
			nodeID := nodes[i].NodeExecutionID
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				for j := 0; j < 3; j++ {
					changed, err := nodesRepo.DispatchNode(ctx, nodeID, 30, "old-master-node", "worker-old")
					if changed {
						atomic.AddInt32(&oldSuccess, 1)
					}
					if errors.Is(err, execution.ErrStaleFencingToken) {
						atomic.AddInt32(&oldStale, 1)
					}
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				changed, err := nodesRepo.DispatchNode(ctx, nodeID, 31, "new-master-node", "worker-new")
				if err != nil || !changed {
					atomic.AddInt32(&newFailed, 1)
					return
				}
				atomic.AddInt32(&newSuccess, 1)
			}()
		}
		close(start)
		wg.Wait()
		if oldSuccess != 0 || oldStale == 0 || newSuccess != rootCount || newFailed != 0 {
			t.Fatalf("concurrent token results oldSuccess=%d oldStale=%d newSuccess=%d newFailed=%d",
				oldSuccess, oldStale, newSuccess, newFailed)
		}
		fence := p6FenceSnapshot(t, shard)
		if fence.CurrentToken != 31 || fence.OwnerInstance != "new-master-inst" {
			t.Fatalf("fence after concurrent operations = %+v", fence)
		}

		for i := range roots {
			node := p6RootNode(t, roots[i].RootExecutionID)
			decision, err := nodesRepo.AcceptNode(ctx, workerAcceptReq(roots[i], node, 31, "worker-new", fmt.Sprintf("run-new-%d", i)))
			if err != nil || decision.Action != execution.AcceptExecute {
				t.Fatalf("AcceptNode root %d = (%+v, %v)", i, decision, err)
			}
			changed, err := nodesRepo.FinishNode(ctx, execution.NodeFinishRequest{
				NodeExecutionID: node.NodeExecutionID,
				RootExecutionID: roots[i].RootExecutionID,
				WorkerID:        "worker-new",
				WorkerRunID:     fmt.Sprintf("run-new-%d", i),
				ExecutionToken:  31,
				Status:          execution.NodeSucceeded,
				ResultSummary:   "new-result",
			})
			if err != nil || !changed {
				t.Fatalf("FinishNode new token root %d = (%v, %v)", i, changed, err)
			}
			// 响应丢失后的重复提交与旧 Token/旧执行覆盖尝试均不得修改终态。
			for _, attempt := range []struct {
				workerID string
				runID    string
				token    uint64
				status   execution.NodeStatus
				summary  string
			}{
				{"worker-new", fmt.Sprintf("run-new-%d", i), 31, execution.NodeSucceeded, "new-result"},
				{"worker-old", fmt.Sprintf("run-new-%d", i), 30, execution.NodeFailed, "old-token-overwrite"},
				{"worker-new", fmt.Sprintf("run-new-%d", i), 31, execution.NodeFailed, "terminal-overwrite"},
			} {
				_, _ = nodesRepo.FinishNode(ctx, execution.NodeFinishRequest{
					NodeExecutionID: node.NodeExecutionID,
					RootExecutionID: roots[i].RootExecutionID,
					WorkerID:        attempt.workerID,
					WorkerRunID:     attempt.runID,
					ExecutionToken:  attempt.token,
					Status:          attempt.status,
					ResultSummary:   attempt.summary,
				})
			}
			finalNode := p6RootNode(t, roots[i].RootExecutionID)
			if finalNode.Status != execution.NodeSucceeded || finalNode.ExecutionToken != 31 ||
				finalNode.ResultSummary != "new-result" {
				t.Fatalf("terminal node overwritten root %d: %+v", i, finalNode)
			}
			root, _, err := execution.AggregateRoot(ctx, roots[i].RootExecutionID)
			if err != nil || root.Status != execution.RootSucceeded {
				t.Fatalf("AggregateRoot root %d = (%+v, %v)", i, root, err)
			}
		}
	})

	t.Run("unknown_query_notfound_no_redispatch_and_retry_isolated", func(t *testing.T) {
		ok, err := fenceRepo.Activate(ctx, shard, 32, "unknown-master-node", "unknown-master-inst")
		if err != nil || !ok {
			t.Fatalf("activate token 32 = (%v, %v)", ok, err)
		}
		root := p6CreateAllowRoot(t, "300", time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		if changed, err := nodesRepo.DispatchNode(ctx, node.NodeExecutionID, 32, "unknown-master-node", "worker-u"); err != nil || !changed {
			t.Fatalf("DispatchNode token 32 = (%v, %v)", changed, err)
		}
		node = p6RootNode(t, root.RootExecutionID)
		decision, err := nodesRepo.AcceptNode(ctx, workerAcceptReq(root, node, 32, "worker-u", "run-u-1"))
		if err != nil || decision.Action != execution.AcceptExecute {
			t.Fatalf("AcceptNode token 32 = (%+v, %v)", decision, err)
		}
		if _, err := nodesRepo.MarkWorkerInterrupted(ctx, "worker-u", "run-u-2"); err != nil {
			t.Fatalf("MarkWorkerInterrupted error = %v", err)
		}
		agg, _, err := execution.AggregateRoot(ctx, root.RootExecutionID)
		if err != nil || agg.Status != execution.RootUnknown {
			t.Fatalf("AggregateRoot unknown = (%+v, %v)", agg, err)
		}
		unknownNode := p6RootNode(t, root.RootExecutionID)
		if unknownNode.Status != execution.NodeUnknown {
			t.Fatalf("unknown node status = %s", unknownNode.Status)
		}

		var runCalls, queryCalls int32
		fake := &fakeMasterWorker{
			onRun: func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
				atomic.AddInt32(&runCalls, 1)
				return nil, fmt.Errorf("Unknown node must not be redispatched")
			},
			queryFn: func(req *pb.NodeQueryReq, call int) (*pb.NodeQueryResp, error) {
				atomic.AddInt32(&queryCalls, 1)
				return &pb.NodeQueryResp{
					NodeExecutionId: req.GetNodeExecutionId(),
					Status:          "",
					Message:         "not_found",
				}, nil
			},
		}
		conn := startFakeMasterWorker(t, fake)
		exec := &MasterExecutor{
			Dial: func(context.Context, string) (*grpc.ClientConn, error) { return conn, nil },
			RootWaitTimeout: 2 * time.Second,
			QueryTimeout:    time.Second,
			PollInterval:    50 * time.Millisecond,
		}
		_ = exec.RunRoot(ctx, root.RootExecutionID)
		if runCalls != 0 || queryCalls != 0 {
			t.Fatalf("Unknown node was queried or redispatched: runCalls=%d queryCalls=%d", runCalls, queryCalls)
		}
		after := p6RootNode(t, root.RootExecutionID)
		if after.Status != execution.NodeUnknown || after.ExecutionToken != 32 ||
			after.DispatchAttempt != unknownNode.DispatchAttempt {
			t.Fatalf("Unknown node changed after NotFound reconcile: %+v", after)
		}
		rootAfter, err := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if err != nil || rootAfter.Status != execution.RootUnknown {
			t.Fatalf("Unknown root changed after NotFound reconcile: root=%+v err=%v", rootAfter, err)
		}

		// Unknown + Retry：创建新的 Retry Root，原 Unknown Root/Node 保持不可变。
		body := fmt.Sprintf(`{"task_id":"300","request_id":"req-p6-unknown-retry","retry_of_root_execution_id":"%s"}`,
			root.RootExecutionID)
		retryRoot, created, err := execution.NewRootCreator().CreateRootWithSnapshot(
			ctx, p6RetryKey(t, execution.TriggerRetry, body), execution.PolicyAllow)
		if err != nil || !created {
			t.Fatalf("create retry root from Unknown = (%+v, %v, %v)", retryRoot, created, err)
		}
		if retryRoot.RetryKind != execution.RetryKindRoot || retryRoot.RetryOfRootID != root.RootExecutionID ||
			retryRoot.RootExecutionID == root.RootExecutionID || retryRoot.ExpectedNodeCount != 1 {
			t.Fatalf("retry root from Unknown = %+v", retryRoot)
		}
		oldNode := p6RootNode(t, root.RootExecutionID)
		if oldNode.Status != execution.NodeUnknown || oldNode.ExecutionToken != 32 {
			t.Fatalf("retry creation modified source Unknown node: %+v", oldNode)
		}
		// 重试 Root 使用新 Token 独立执行，旧 Unknown 不参与重派。
		ok, err = fenceRepo.Activate(ctx, shard, 33, "retry-master-node", "retry-master-inst")
		if err != nil || !ok {
			t.Fatalf("activate token 33 = (%v, %v)", ok, err)
		}
		fake.mu.Lock()
		fake.onRun = nil
		fake.queryFn = nil
		fake.mu.Unlock()
		if err := exec.RunRoot(ctx, retryRoot.RootExecutionID); err != nil {
			t.Fatalf("RunRoot retry = %v", err)
		}
		retryAgg, err := execution.NewMySQLRootExecutionRepo().Get(ctx, retryRoot.RootExecutionID)
		if err != nil || retryAgg.Status != execution.RootSucceeded {
			t.Fatalf("retry root final = %+v err=%v", retryAgg, err)
		}
		retryNode := p6RootNode(t, retryRoot.RootExecutionID)
		if retryNode.Status != execution.NodeSucceeded || retryNode.ExecutionToken != 33 {
			t.Fatalf("retry node = %+v, want Succeeded token 33", retryNode)
		}
		oldNodeAgain := p6RootNode(t, root.RootExecutionID)
		if oldNodeAgain.Status != execution.NodeUnknown || oldNodeAgain.ExecutionToken != 32 {
			t.Fatalf("retry execution modified old Unknown node: %+v", oldNodeAgain)
		}
		oldRootAgain, err := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if err != nil || oldRootAgain.Status != execution.RootUnknown {
			t.Fatalf("retry execution modified old Unknown root: %+v err=%v", oldRootAgain, err)
		}
	})

	t.Run("finish_response_lost_idempotent_retry", func(t *testing.T) {
		ok, err := fenceRepo.Activate(ctx, shard, 34, "finish-master-node", "finish-master-inst")
		if err != nil || !ok {
			t.Fatalf("activate token 34 = (%v, %v)", ok, err)
		}
		root := p6CreateAllowRoot(t, "300", time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		if changed, err := nodesRepo.DispatchNode(ctx, node.NodeExecutionID, 34, "finish-master-node", "worker-f"); err != nil || !changed {
			t.Fatalf("DispatchNode token 34 = (%v, %v)", changed, err)
		}
		node = p6RootNode(t, root.RootExecutionID)
		decision, err := nodesRepo.AcceptNode(ctx, workerAcceptReq(root, node, 34, "worker-f", "run-f-1"))
		if err != nil || decision.Action != execution.AcceptExecute {
			t.Fatalf("AcceptNode token 34 = (%+v, %v)", decision, err)
		}
		finishReq := execution.NodeFinishRequest{
			NodeExecutionID: node.NodeExecutionID,
			RootExecutionID: root.RootExecutionID,
			WorkerID:        "worker-f",
			WorkerRunID:     "run-f-1",
			ExecutionToken:  34,
			Status:          execution.NodeSucceeded,
			ResultSummary:   "committed-once",
		}
		ok1, err := nodesRepo.FinishNode(ctx, finishReq)
		if err != nil || !ok1 {
			t.Fatalf("first FinishNode = (%v, %v)", ok1, err)
		}
		// 模拟 Worker 未收到成功响应后重试同一 FinishNode：幂等且终态不变。
		ok2, err2 := nodesRepo.FinishNode(ctx, finishReq)
		if err2 != nil {
			t.Fatalf("idempotent FinishNode returned error: %v", err2)
		}
		_ = ok2
		bad := finishReq
		bad.Status = execution.NodeFailed
		bad.ResultSummary = "late-overwrite"
		if changed, err := nodesRepo.FinishNode(ctx, bad); err != nil || changed {
			t.Fatalf("terminal overwrite FinishNode = (%v, %v)", changed, err)
		}
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeSucceeded || finalNode.ResultSummary != "committed-once" ||
			finalNode.ExecutionToken != 34 || finalNode.DispatchAttempt != 1 {
			t.Fatalf("node after idempotent/terminal FinishNode = %+v", finalNode)
		}
		rootAgg, _, err := execution.AggregateRoot(ctx, root.RootExecutionID)
		if err != nil || rootAgg.Status != execution.RootSucceeded {
			t.Fatalf("root aggregate after finish = (%+v, %v)", rootAgg, err)
		}
	})

	t.Run("mysql_outage_recovery_scan_real_process_and_restore", func(t *testing.T) {
		etcdEndpoints := os.Getenv("CROCODILE_TEST_ETCD_ENDPOINTS")
		if etcdEndpoints == "" {
			t.Skip("CROCODILE_TEST_ETCD_ENDPOINTS is not set")
		}
		etcdEndpoint := strings.Split(etcdEndpoints, ",")[0]
		const taskID = "309"
		p6InsertTaskByID(t, taskID)
		workerAddr, _ := startP6FakeWorker(t)
		dbProxy := p6ProxyMySQL(t)
		masterDSN := p6RewriteMySQLDSNToProxy(t, dsn, dbProxy.Addr())
		keyPrefix := fmt.Sprintf("/crocodile-p6-dboutage-%d", time.Now().UnixNano())
		const masterNodeID = "p6-dboutage-master"
		taskShard := execution.ShardOfTask(taskID)
		proc := startP6MasterProc(t, masterDSN, etcdEndpoint, keyPrefix, masterNodeID, "inst-db-m1", taskID)
		proc.waitForPrefix("P6 STARTED", 15*time.Second)
		token, _ := waitP6StableOwner(t, proc, taskShard, "inst-db-m1", 30*time.Second)

		root := p6CreateAllowRoot(t, taskID, time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		if node.Status != execution.NodePending {
			t.Fatalf("node before DB outage = %s, want Pending", node.Status)
		}
		// 真实 TCP 代理切断 Master 到 MySQL 的连接：恢复扫描必须失败但不能破坏状态。
		dbProxy.SetMode(proxyCut)
		time.Sleep(150 * time.Millisecond)
		proc.send("RECOVER " + workerAddr)
		proc.waitForPrefix("P6 RECOVER_DONE", 20*time.Second)
		stillRoot, err := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if err != nil || stillRoot.Status != execution.RootPending {
			t.Fatalf("root after MySQL-down recovery scan = %+v err=%v, want Pending", stillRoot, err)
		}
		if fence := p6FenceSnapshot(t, taskShard); fence.CurrentToken != token || fence.OwnerInstance != "inst-db-m1" {
			t.Fatalf("fence changed during MySQL outage = %+v", fence)
		}

		// 恢复 MySQL 网络：同一 Master 进程与新连接重新对账并恢复 Root。
		dbProxy.SetMode(proxyPass)
		time.Sleep(300 * time.Millisecond)
		proc.send("RECOVER " + workerAddr)
		proc.waitForPrefix("P6 RECOVER_DONE", 25 * time.Second)
		p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeSucceeded || finalNode.ExecutionToken != token || finalNode.DispatchAttempt != 1 {
			t.Fatalf("node after MySQL restore recovery = %+v, want token=%d attempt=1", finalNode, token)
		}
		proc.gracefulExit(5 * time.Second)
	})
}
