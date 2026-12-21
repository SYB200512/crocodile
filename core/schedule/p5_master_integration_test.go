package schedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/schedule/shard"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const p5MasterLogDDL = "CREATE TABLE IF NOT EXISTS `crocodile_log` (" +
	"`id` INT AUTO_INCREMENT, `name` VARCHAR(30) NOT NULL DEFAULT '', `taskid` CHAR(20) NOT NULL DEFAULT ''," +
	"`starttime` BIGINT NOT NULL DEFAULT 0, `endtime` BIGINT NOT NULL DEFAULT 0," +
	"`totalruntime` INT NOT NULL DEFAULT 0, `status` INT NOT NULL DEFAULT 0," +
	"`taskresps` MEDIUMTEXT, `triggertype` INT NOT NULL DEFAULT 0, `errcode` INT NOT NULL DEFAULT 0," +
	"`errmsg` TEXT, `errtasktype` INT NOT NULL DEFAULT 0, `errtaskid` CHAR(20) NOT NULL DEFAULT ''," +
	"`errtask` CHAR(30) NOT NULL DEFAULT '', `root_execution_id` VARCHAR(64) NOT NULL DEFAULT ''," +
	"PRIMARY KEY (`id`), KEY `idx_log_root` (`root_execution_id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"

type fakeMasterWorker struct {
	pb.UnimplementedTaskServer
	mu        sync.Mutex
	reqs      []*pb.TaskReq
	queryReqs []*pb.NodeQueryReq
	cancel    []*pb.CancelNodeReq
	onRun     func(req *pb.TaskReq, call int) (*pb.TaskResp, error)
	queryFn   func(req *pb.NodeQueryReq, call int) (*pb.NodeQueryResp, error)
}

func (f *fakeMasterWorker) RunTask(req *pb.TaskReq, stream pb.Task_RunTaskServer) error {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	call := len(f.reqs)
	fn := f.onRun
	f.mu.Unlock()
	if fn == nil {
		fn = simulateWorkerAcceptFinish
	}
	final, err := fn(req, call)
	if final != nil {
		_ = stream.Send(final)
	}
	return err
}

func (f *fakeMasterWorker) QueryNodeExecution(ctx context.Context, req *pb.NodeQueryReq) (*pb.NodeQueryResp, error) {
	f.mu.Lock()
	f.queryReqs = append(f.queryReqs, req)
	call := len(f.queryReqs)
	fn := f.queryFn
	f.mu.Unlock()
	if fn != nil {
		return fn(req, call)
	}
	node, err := execution.NewMySQLNodeExecutionRepo().Get(ctx, req.GetNodeExecutionId())
	if err != nil {
		return nil, err
	}
	if node.RootExecutionID != req.GetRootExecutionId() {
		return nil, fmt.Errorf("query root mismatch")
	}
	return &pb.NodeQueryResp{
		NodeExecutionId: node.NodeExecutionID,
		Status:          string(node.Status),
		WorkerRunId:     node.WorkerRunID,
		Message:         "ledger",
	}, nil
}

func (f *fakeMasterWorker) CancelExecution(ctx context.Context, req *pb.CancelNodeReq) (*pb.CancelNodeResp, error) {
	f.mu.Lock()
	f.cancel = append(f.cancel, req)
	f.mu.Unlock()
	return &pb.CancelNodeResp{Status: "ok"}, nil
}

func (f *fakeMasterWorker) runCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func (f *fakeMasterWorker) runRequests() []*pb.TaskReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*pb.TaskReq, len(f.reqs))
	copy(out, f.reqs)
	return out
}

func workerRunIDFor(nodeID string) string { return "wrun-" + nodeID }

// simulateWorkerAcceptFinish 在真实 MySQL 台账上执行 Worker AcceptNode +
// FinishNode，模拟正常 Worker 接受并执行完成。
func simulateWorkerAcceptFinish(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
	return workerAcceptAndFinish(req, execution.NodeSucceeded, 0, "")
}

func workerAcceptAndFinish(req *pb.TaskReq, finalStatus execution.NodeStatus, code int, errMsg string) (*pb.TaskResp, error) {
	ctx := context.Background()
	repo := execution.NewMySQLNodeExecutionRepo()
	decision, err := repo.AcceptNode(ctx, execution.NodeAcceptRequest{
		RootExecutionID: req.GetRootExecutionId(),
		NodeExecutionID: req.GetNodeExecutionId(),
		NodePath:        req.GetNodePath(),
		SnapshotID:      req.GetSnapshotId(),
		TaskID:          req.GetTaskId(),
		TaskType:        req.GetTaskType(),
		TaskData:        req.GetTaskData(),
		ShardID:         int(req.GetShardId()),
		FencingToken:    req.GetFencingToken(),
		DispatchAttempt: int(req.GetDispatchAttempt()),
		WorkerID:        "worker-1",
		WorkerRunID:     workerRunIDFor(req.GetNodeExecutionId()),
		LeaseTTL:        30 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	if decision.Action != execution.AcceptExecute {
		return &pb.TaskResp{
			RootExecutionId: req.GetRootExecutionId(),
			NodeExecutionId: req.GetNodeExecutionId(),
			Phase:           taskPhaseRejected,
			Status:          string(decision.Status),
			Message:         decision.Reason,
			DispatchAttempt: req.GetDispatchAttempt(),
		}, nil
	}
	if finalStatus != "" {
		ok, err := repo.FinishNode(ctx, execution.NodeFinishRequest{
			NodeExecutionID: req.GetNodeExecutionId(),
			RootExecutionID: req.GetRootExecutionId(),
			WorkerID:        "worker-1",
			WorkerRunID:     workerRunIDFor(req.GetNodeExecutionId()),
			ExecutionToken:  req.GetFencingToken(),
			Status:          finalStatus,
			ResultCode:      code,
			ResultSummary:   "fake-worker",
			LastError:       errMsg,
		})
		if err != nil || !ok {
			return nil, fmt.Errorf("fake FinishNode failed: ok=%v err=%v", ok, err)
		}
	}
	return &pb.TaskResp{
		RootExecutionId: req.GetRootExecutionId(),
		NodeExecutionId: req.GetNodeExecutionId(),
		Phase:           taskPhaseFinished,
		Status:          string(finalStatus),
		ExitCode:        int32(code),
		WorkerRunId:     workerRunIDFor(req.GetNodeExecutionId()),
		DispatchAttempt: req.GetDispatchAttempt(),
	}, nil
}

func startFakeMasterWorker(t *testing.T, srv pb.TaskServer) *grpc.ClientConn {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	gs := grpc.NewServer()
	pb.RegisterTaskServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithInsecure())
	if err != nil {
		t.Fatalf("grpc.Dial() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func p5CreateMasterLogTable(t *testing.T) {
	t.Helper()
	conn, err := db.GetConn(context.Background())
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), p5MasterLogDDL); err != nil {
		t.Fatalf("create crocodile_log error = %v", err)
	}
}

func p5MasterExecutor(conn *grpc.ClientConn) *MasterExecutor {
	return &MasterExecutor{
		Dial: func(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
			return conn, nil
		},
		MaxRedispatch:   2,
		RootWaitTimeout: 3 * time.Second,
		QueryTimeout:    2 * time.Second,
		PollInterval:    20 * time.Millisecond,
	}
}

func TestP5MasterDispatchFullIdentityAggregateIdempotentAndLog(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)
	exec := p5MasterExecutor(conn)
	ctx := context.Background()

	planTime := int64(1700000000123)
	root, err := exec.RunAutoRoot(ctx, "100", planTime)
	if err != nil {
		t.Fatalf("RunAutoRoot() error = %v", err)
	}
	if root.Status != execution.RootSucceeded || root.ExpectedNodeCount != 3 || root.FinishedAt == 0 {
		t.Fatalf("root = %+v", root)
	}
	reqs := fake.runRequests()
	if len(reqs) != 3 {
		t.Fatalf("RunTask calls = %d, want 3", len(reqs))
	}
	seenNodes := map[string]bool{}
	for _, req := range reqs {
		if req.GetRootExecutionId() != root.RootExecutionID || req.GetNodeExecutionId() == "" ||
			req.GetNodePath() == "" || req.GetSnapshotId() != root.SnapshotID {
			t.Fatalf("TaskReq identity incomplete: %+v", req)
		}
		if req.GetShardId() != int32(root.ShardID) || req.GetFencingToken() != 7 ||
			req.GetDispatchAttempt() != 1 || req.GetTriggerType() != string(execution.TriggerAuto) ||
			req.GetPlanTimeMs() != planTime || len(req.GetTaskData()) == 0 || !json.Valid(req.GetTaskData()) {
			t.Fatalf("TaskReq fields wrong: %+v", req)
		}
		if seenNodes[req.GetNodeExecutionId()] {
			t.Fatalf("node %s dispatched twice", req.GetNodeExecutionId())
		}
		seenNodes[req.GetNodeExecutionId()] = true
		node, err := execution.NewMySQLNodeExecutionRepo().Get(ctx, req.GetNodeExecutionId())
		if err != nil || node.Status != execution.NodeSucceeded || node.ShardID != root.ShardID ||
			node.RootExecutionID != root.RootExecutionID || node.NodePath != req.GetNodePath() {
			t.Fatalf("persisted node = (%+v, %v)", node, err)
		}
	}
	// Repeated auto trigger with the same plan time is idempotent: same Root,
	// no additional RunTask / node execution.
	rootAgain, err := exec.RunAutoRoot(ctx, "100", planTime)
	if err != nil || rootAgain.RootExecutionID != root.RootExecutionID || rootAgain.Status != execution.RootSucceeded {
		t.Fatalf("idempotent RunAutoRoot() = (%+v, %v)", rootAgain, err)
	}
	if fake.runCount() != 3 {
		t.Fatalf("idempotent trigger caused extra RunTask calls: %d", fake.runCount())
	}
	// Log association: crocodile_log.root_execution_id links the terminal log.
	var extra, linked int
	connDB, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer connDB.Close()
	if err := connDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM crocodile_log WHERE root_execution_id = ? AND status = 1 AND taskid = '100'",
		root.RootExecutionID).Scan(&linked); err != nil || linked != 1 {
		t.Fatalf("linked log count = (%d, %v), want 1", linked, err)
	}
	_ = connDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM crocodile_log").Scan(&extra)
	if extra < 1 {
		t.Fatalf("expected execution log rows, got %d", extra)
	}
}

func TestP5MasterRPCUncertainReconciliationNoBlindReExecution(t *testing.T) {
	t.Run("accepted_response_lost_query_running_no_redispatch", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		var firstNodeID string
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			if call == 1 {
				firstNodeID = req.GetNodeExecutionId()
				// Worker accepted (Running) then response was lost.
				resp, err := workerAcceptAndFinish(req, "", 0, "")
				if err != nil {
					return nil, err
				}
				_ = resp
				return nil, status.Error(codes.Unavailable, "response lost after accept")
			}
			return simulateWorkerAcceptFinish(req, call)
		}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		exec.RootWaitTimeout = 250 * time.Millisecond
		ctx := context.Background()
		root, err := exec.RunAutoRoot(ctx, "100", 1700000001000)
		if err != nil {
			t.Fatalf("RunAutoRoot() error = %v", err)
		}
		if root.Status != execution.RootRunning {
			t.Fatalf("root after accepted+lost = %+v, want Running (never Failed)", root)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1 (no blind re-execution)", fake.runCount())
		}
		node, _ := execution.NewMySQLNodeExecutionRepo().Get(ctx, firstNodeID)
		if node.Status != execution.NodeRunning || node.DispatchAttempt != 1 {
			t.Fatalf("accepted node = %+v, want Running attempt 1", node)
		}
		// Query was consulted and identity matched.
		fake.mu.Lock()
		q := append([]*pb.NodeQueryReq(nil), fake.queryReqs...)
		fake.mu.Unlock()
		if len(q) == 0 || q[0].GetNodeExecutionId() != firstNodeID || q[0].GetRootExecutionId() != root.RootExecutionID {
			t.Fatalf("query requests = %+v", q)
		}
		// Once the real result is persisted, later Master recovery converges to
		// Succeeded without re-dispatching the already accepted node.
		if ok, err := execution.NewMySQLNodeExecutionRepo().FinishNode(ctx, execution.NodeFinishRequest{
			NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
			WorkerID: "worker-1", WorkerRunID: workerRunIDFor(node.NodeExecutionID), ExecutionToken: 7,
			Status: execution.NodeSucceeded, ResultCode: 0, ResultSummary: "confirmed",
		}); err != nil || !ok {
			t.Fatalf("FinishNode(confirmed) = (%v, %v)", ok, err)
		}
		exec.RootWaitTimeout = 3 * time.Second
		if err := exec.RunRoot(ctx, root.RootExecutionID); err != nil {
			t.Fatalf("RunRoot(recover) error = %v", err)
		}
		final, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if final.Status != execution.RootSucceeded {
			t.Fatalf("final root = %+v, want Succeeded", final)
		}
		// Parent dispatched once, master+child once each -> 3 total.
		if fake.runCount() != 3 {
			t.Fatalf("RunTask calls after recovery = %d, want 3", fake.runCount())
		}
	})

	t.Run("completed_response_lost_query_converges", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			// Worker accepts and finishes successfully, then the response is lost.
			if _, err := simulateWorkerAcceptFinish(req, call); err != nil {
				return nil, err
			}
			return nil, status.Error(codes.Unavailable, "response lost after finish")
		}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		ctx := context.Background()
		root, err := exec.RunAutoRoot(ctx, "100", 1700000002000)
		if err != nil {
			t.Fatalf("RunAutoRoot() error = %v", err)
		}
		if root.Status != execution.RootSucceeded {
			t.Fatalf("root = %+v, want Succeeded via ledger/query convergence", root)
		}
		if fake.runCount() != 3 {
			t.Fatalf("RunTask calls = %d, want exactly 3 (one per node, no re-execution)", fake.runCount())
		}
		for _, req := range fake.runRequests() {
			if req.GetDispatchAttempt() != 1 {
				t.Fatalf("node re-dispatched after completed+lost response: %+v", req)
			}
		}
	})

	t.Run("not_accepted_query_failed_safe_redispatch_same_node", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		var parentNodeID string
		var firstAttemptReqs int
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			if req.GetNodePath() != "" && len(parentNodeID) == 0 || (parentNodeID == req.GetNodeExecutionId() && firstAttemptReqs == 0) {
				parentNodeID = req.GetNodeExecutionId()
				firstAttemptReqs++
				// First attempt: disconnect before Worker acceptance.
				return nil, status.Error(codes.Unavailable, "disconnect before accept")
			}
			return simulateWorkerAcceptFinish(req, call)
		}
		fake.queryFn = func(req *pb.NodeQueryReq, call int) (*pb.NodeQueryResp, error) {
			// Query itself fails / is unavailable; must not be treated as
			// "not executed" by itself. Redispatch requires primary readback.
			return nil, status.Error(codes.Unavailable, "query unavailable")
		}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		exec.MaxRedispatch = 1
		ctx := context.Background()
		root, err := exec.RunAutoRoot(ctx, "100", 1700000003000)
		if err != nil {
			t.Fatalf("RunAutoRoot() error = %v", err)
		}
		if root.Status != execution.RootSucceeded {
			t.Fatalf("root = %+v, want Succeeded after safe redispatch", root)
		}
		var parentReqs []*pb.TaskReq
		for _, req := range fake.runRequests() {
			if req.GetNodeExecutionId() == parentNodeID {
				parentReqs = append(parentReqs, req)
			}
		}
		if len(parentReqs) != 2 {
			t.Fatalf("parent RunTask attempts = %d, want 2 (initial + one safe redispatch)", len(parentReqs))
		}
		if parentReqs[0].GetDispatchAttempt() != 1 || parentReqs[1].GetDispatchAttempt() != 2 ||
			parentReqs[0].GetNodeExecutionId() != parentReqs[1].GetNodeExecutionId() {
			t.Fatalf("parent attempts = [%d,%d] same node=%v, want attempts [1,2] on same NodeExecutionID",
				parentReqs[0].GetDispatchAttempt(), parentReqs[1].GetDispatchAttempt(), parentReqs[0].GetNodeExecutionId() == parentReqs[1].GetNodeExecutionId())
		}
		node, _ := execution.NewMySQLNodeExecutionRepo().Get(ctx, parentNodeID)
		if node.Status != execution.NodeSucceeded || node.DispatchAttempt != 2 {
			t.Fatalf("parent node = %+v, want Succeeded attempt 2", node)
		}
	})

	t.Run("query_unknown_never_redispatched", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		var nodeID string
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			if len(nodeID) == 0 {
				nodeID = req.GetNodeExecutionId()
				if _, err := workerAcceptAndFinish(req, "", 0, ""); err != nil {
					return nil, err
				}
				if _, err := execution.NewMySQLNodeExecutionRepo().MarkExpiredLeases(context.Background(), time.Now().Add(24*time.Hour).UnixMilli()); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.Unavailable, "response lost, lease expired")
			}
			return simulateWorkerAcceptFinish(req, call)
		}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		exec.RootWaitTimeout = 150 * time.Millisecond
		ctx := context.Background()
		root, err := exec.RunAutoRoot(ctx, "100", 1700000004000)
		if err != nil {
			t.Fatalf("RunAutoRoot() error = %v", err)
		}
		if root.Status != execution.RootUnknown {
			t.Fatalf("root = %+v, want Unknown", root)
		}
		// The Unknown node must never be re-dispatched; master/child may run once.
		var unknownNodeReqs int
		for _, req := range fake.runRequests() {
			if req.GetNodeExecutionId() == nodeID {
				unknownNodeReqs++
			}
		}
		if unknownNodeReqs != 1 {
			t.Fatalf("unknown node RunTask calls = %d, want 1 (never re-executed)", unknownNodeReqs)
		}
		node, _ := execution.NewMySQLNodeExecutionRepo().Get(ctx, nodeID)
		if node.Status != execution.NodeUnknown {
			t.Fatalf("node = %+v, want Unknown", node)
		}
	})
}

func TestP5UnknownRecoveryNoRedispatchAndQueryNotFoundSafety(t *testing.T) {
	t.Run("unknown_root_recovery_never_redispatches", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		var unknownNodeID string
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			if len(unknownNodeID) == 0 {
				unknownNodeID = req.GetNodeExecutionId()
				if _, err := workerAcceptAndFinish(req, "", 0, ""); err != nil {
					return nil, err
				}
				// 执行中租约过期 -> Unknown；同时 RPC 响应丢失。
				if _, err := execution.NewMySQLNodeExecutionRepo().MarkExpiredLeases(context.Background(), time.Now().Add(24*time.Hour).UnixMilli()); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.Unavailable, "lease expired + response lost")
			}
			return simulateWorkerAcceptFinish(req, call)
		}
		fake.queryFn = func(req *pb.NodeQueryReq, call int) (*pb.NodeQueryResp, error) {
			return nil, status.Error(codes.Unavailable, "query timeout")
		}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		exec.RootWaitTimeout = 150 * time.Millisecond
		ctx := context.Background()
		root, err := exec.RunAutoRoot(ctx, "100", 1700000010000)
		if err != nil || root.Status != execution.RootUnknown {
			t.Fatalf("root = (%+v, %v), want Unknown", root, err)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1", fake.runCount())
		}
		// Recovery scan must keep Unknown, not treat it as Pending/Dispatched.
		if err := exec.RecoverExecutionsOnce(ctx); err != nil {
			t.Fatalf("RecoverExecutionsOnce() error = %v", err)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls after recovery = %d, want 1 (Unknown never redispatched)", fake.runCount())
		}
		node, _ := execution.NewMySQLNodeExecutionRepo().Get(ctx, unknownNodeID)
		if node.Status != execution.NodeUnknown {
			t.Fatalf("node after recovery = %+v, want Unknown", node)
		}
		after, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if after.Status != execution.RootUnknown {
			t.Fatalf("root after recovery = %+v, want Unknown", after)
		}
	})

	t.Run("query_not_found_but_primary_running_no_redispatch", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		var nodeID string
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			if len(nodeID) == 0 {
				nodeID = req.GetNodeExecutionId()
				if _, err := workerAcceptAndFinish(req, "", 0, ""); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.Unavailable, "response lost after accept")
			}
			return simulateWorkerAcceptFinish(req, call)
		}
		fake.queryFn = func(req *pb.NodeQueryReq, call int) (*pb.NodeQueryResp, error) {
			// Worker 查询返回未找到/空状态；主库状态才是权威。
			return &pb.NodeQueryResp{NodeExecutionId: req.GetNodeExecutionId(), Status: "", Message: "not_found"}, nil
		}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		exec.RootWaitTimeout = 150 * time.Millisecond
		ctx := context.Background()
		root, err := exec.RunAutoRoot(ctx, "100", 1700000011000)
		if err != nil || root.Status != execution.RootRunning {
			t.Fatalf("root = (%+v, %v), want Running", root, err)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1 (Query NotFound cannot override Running ledger)", fake.runCount())
		}
		node, _ := execution.NewMySQLNodeExecutionRepo().Get(ctx, nodeID)
		if node.Status != execution.NodeRunning || node.DispatchAttempt != 1 {
			t.Fatalf("node = %+v, want Running attempt 1", node)
		}
	})

	t.Run("root_cancel_during_rpc_blocks_redispatch", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		var rootID string
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			if rootID == "" {
				rootID = req.GetRootExecutionId()
				if _, err := execution.NewMySQLRootExecutionRepo().RequestRootCancel(context.Background(), rootID, "cancel during rpc"); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.Unavailable, "rpc timeout after cancel")
			}
			return simulateWorkerAcceptFinish(req, call)
		}
		fake.queryFn = func(req *pb.NodeQueryReq, call int) (*pb.NodeQueryResp, error) {
			return &pb.NodeQueryResp{NodeExecutionId: req.GetNodeExecutionId(), Status: "", Message: "not_found"}, nil
		}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		exec.RootWaitTimeout = 150 * time.Millisecond
		ctx := context.Background()
		root, err := exec.RunAutoRoot(ctx, "100", 1700000012000)
		if err != nil {
			t.Fatalf("RunAutoRoot() error = %v", err)
		}
		if root.CancelRequested != true || root.Status != execution.RootCanceled {
			t.Fatalf("root = %+v, want Canceled", root)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1 (canceled root must not redispatch)", fake.runCount())
		}
	})

	t.Run("lost_shard_ownership_blocks_dispatch_and_recovery", func(t *testing.T) {
		setupWorkerTestDB(t)
		activateWorkerTestFence(t, 7)
		p5CreateMasterLogTable(t)
		fake := &fakeMasterWorker{}
		conn := startFakeMasterWorker(t, fake)
		exec := p5MasterExecutor(conn)
		ctx := context.Background()
		req, _ := execution.ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"p5-lost-ownership"}`), execution.TriggerManual)
		key, _ := execution.BuildAPIRequestKey(req)
		root, _, err := execution.NewRootCreator().CreateRootWithSnapshot(ctx, key, execution.PolicyAllow)
		if err != nil {
			t.Fatalf("CreateRootWithSnapshot() error = %v", err)
		}
		sh, err := shard.NewSharder(shard.Config{NodeID: "master-1", Nodes: []string{"master-1"}, ShardCount: 256})
		if err != nil {
			t.Fatalf("NewSharder() error = %v", err)
		}
		oldCron := Cron2
		Cron2 = &cacheSchedule2{own: &ownershipManager{
			sharderRef: sh,
			ownedMap:   map[int]bool{},
		}}
		t.Cleanup(func() { Cron2 = oldCron })
		if err := exec.RunRoot(ctx, root.RootExecutionID); !errors.Is(err, execution.ErrStaleFencingToken) {
			t.Fatalf("RunRoot(lost ownership) err = %v, want ErrStaleFencingToken", err)
		}
		if fake.runCount() != 0 {
			t.Fatalf("RunTask calls after losing ownership = %d, want 0", fake.runCount())
		}
		// Recovery scan skips roots whose shard is not owned by this Master.
		if err := exec.RecoverExecutionsOnce(ctx); err != nil {
			t.Fatalf("RecoverExecutionsOnce() error = %v", err)
		}
		if fake.runCount() != 0 {
			t.Fatalf("RunTask calls after recovery without ownership = %d, want 0", fake.runCount())
		}
		nodes, _ := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, root.RootExecutionID)
		for _, n := range nodes {
			if n.Status != execution.NodePending {
				t.Fatalf("node changed without ownership: %+v", n)
			}
		}
	})
}

func TestP5MasterNodeRetryExecutesOnlyTargetNode(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	fake := &fakeMasterWorker{}
	failChild := true
	fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
		if failChild && req.GetTaskId() == "200" {
			return workerAcceptAndFinish(req, execution.NodeFailed, 2, "child business failure")
		}
		return simulateWorkerAcceptFinish(req, call)
	}
	conn := startFakeMasterWorker(t, fake)
	exec := p5MasterExecutor(conn)
	ctx := context.Background()
	src, err := exec.RunAutoRoot(ctx, "100", 1700000013000)
	if err != nil || src.Status != execution.RootFailed {
		t.Fatalf("source root = (%+v, %v), want Failed", src, err)
	}
	srcNodes, _ := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, src.RootExecutionID)
	if len(srcNodes) != 3 {
		t.Fatalf("source nodes = %d, want 3", len(srcNodes))
	}
	var failedChild execution.NodeExecution
	for _, n := range srcNodes {
		if n.Status == execution.NodeFailed {
			failedChild = n
		}
	}
	if failedChild.NodeExecutionID == "" || failedChild.TaskID != "200" || failedChild.NodePath == "" {
		t.Fatalf("failed child node not found: %+v", failedChild)
	}
	fake.mu.Lock()
	srcRunCount := len(fake.reqs)
	fake.mu.Unlock()
	failChild = false

	retryBody := []byte(fmt.Sprintf(`{"task_id":"100","request_id":"p5-node-retry-e2e","retry_of_root_execution_id":"%s","retry_of_node_execution_id":"%s"}`,
		src.RootExecutionID, failedChild.NodeExecutionID))
	retryRoot, err := exec.RunAPIRequest(ctx, execution.TriggerRetry, retryBody)
	if err != nil {
		t.Fatalf("RunAPIRequest(node retry) error = %v", err)
	}
	if retryRoot == nil || retryRoot.Status != execution.RootSucceeded || retryRoot.RetryKind != execution.RetryKindNode || retryRoot.ExpectedNodeCount != 1 {
		t.Fatalf("retry root = %+v, want Succeeded node-retry expected=1", retryRoot)
	}
	fake.mu.Lock()
	totalReqs := len(fake.reqs)
	retryReqs := append([]*pb.TaskReq(nil), fake.reqs[srcRunCount:]...)
	fake.mu.Unlock()
	if totalReqs-srcRunCount != 1 || len(retryReqs) != 1 {
		t.Fatalf("retry RunTask calls = %d, want 1 (only target node; snapshot parent/master/child not re-run)", len(retryReqs))
	}
	rr := retryReqs[0]
	retryNodes, _ := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, retryRoot.RootExecutionID)
	if len(retryNodes) != 1 {
		t.Fatalf("retry nodes = %d, want 1", len(retryNodes))
	}
	rn := retryNodes[0]
	if rn.NodePath != failedChild.NodePath || rn.NodeRetrySeq != failedChild.NodeRetrySeq+1 ||
		rn.RetryOfNodeExecutionID != failedChild.NodeExecutionID || rn.NodeExecutionID != rr.GetNodeExecutionId() ||
		rr.GetNodePath() != failedChild.NodePath || rr.GetTaskId() != "200" {
		t.Fatalf("retry node identity mismatch: node=%+v req=%+v", rn, rr)
	}
	retrySnap, _ := execution.NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, retryRoot.RootExecutionID)
	srcSnap, _ := execution.NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, src.RootExecutionID)
	if retrySnap == nil || srcSnap == nil || retrySnap.SourceSnapshotID != srcSnap.SnapshotID || retrySnap.SnapshotID == srcSnap.SnapshotID {
		t.Fatalf("retry snapshot = %+v, source = %+v", retrySnap, srcSnap)
	}
	// Source Root/Node unchanged.
	srcAfter, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, src.RootExecutionID)
	childAfter, _ := execution.NewMySQLNodeExecutionRepo().Get(ctx, failedChild.NodeExecutionID)
	if srcAfter.Status != execution.RootFailed || childAfter.Status != execution.NodeFailed {
		t.Fatalf("source mutated by node retry: root=%+v node=%+v", srcAfter, childAfter)
	}
}

func TestP5MasterRestartTakeoverRecoveryStates(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	ctx := context.Background()
	shardID := execution.ShardOfTask("100")
	// Master A creates root1 with active root and dispatches node0 under token 7.
	req1, _ := execution.ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"p5-takeover-root1"}`), execution.TriggerManual)
	key1, _ := execution.BuildAPIRequestKey(req1)
	root1, _, err := execution.NewRootCreator().CreateRootWithSnapshot(ctx, key1, execution.PolicyAllow)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot(root1) error = %v", err)
	}
	nodes1, _ := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, root1.RootExecutionID)
	if ok, err := execution.NewMySQLNodeExecutionRepo().DispatchNode(ctx, nodes1[0].NodeExecutionID, 7, "owner-a", "worker-a"); err != nil || !ok {
		t.Fatalf("A DispatchNode() = (%v, %v)", ok, err)
	}
	// root2 created while root1 active -> Queued with expected=0.
	req2, _ := execution.ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"p5-takeover-root2"}`), execution.TriggerManual)
	key2, _ := execution.BuildAPIRequestKey(req2)
	root2, _, err := execution.NewRootCreator().CreateRootWithSnapshot(ctx, key2, execution.PolicyQueue)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot(root2) error = %v", err)
	}
	if root2.Status != execution.RootQueued || root2.ExpectedNodeCount != 0 {
		t.Fatalf("root2 = %+v, want Queued expected=0", root2)
	}
	// A loses ownership, B activates higher Fence token on the same Shard.
	if ok, err := execution.NewMySQLShardFenceRepo().Activate(ctx, shardID, 8, "owner-b", "inst-b"); err != nil || !ok {
		t.Fatalf("Activate(token 8) = (%v, %v)", ok, err)
	}
	if _, err := execution.NewMySQLNodeExecutionRepo().RedispatchNode(ctx, nodes1[0].NodeExecutionID, 7, ""); !errors.Is(err, execution.ErrStaleFencingToken) {
		t.Fatalf("old token redispatch err = %v, want ErrStaleFencingToken", err)
	}
	if _, err := execution.NewMySQLNodeExecutionRepo().DispatchNode(ctx, nodes1[1].NodeExecutionID, 7, "owner-a", "worker-a"); !errors.Is(err, execution.ErrStaleFencingToken) {
		t.Fatalf("old token dispatch err = %v, want ErrStaleFencingToken", err)
	}
	// Master B owns the shard and recovers root1 (Running with Dispatched node)
	// and root2 (Queued) using only token 8.
	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)
	exec := p5MasterExecutor(conn)
	exec.RootWaitTimeout = 2 * time.Second
	sh, err := shard.NewSharder(shard.Config{NodeID: "master-2", Nodes: []string{"master-2"}, ShardCount: 256})
	if err != nil {
		t.Fatalf("NewSharder() error = %v", err)
	}
	oldCron := Cron2
	Cron2 = &cacheSchedule2{own: &ownershipManager{
		sharderRef: sh,
		ownedMap:   map[int]bool{shardID: true},
	}}
	t.Cleanup(func() { Cron2 = oldCron })

	if err := exec.RecoverExecutionsOnce(ctx); err != nil {
		t.Fatalf("RecoverExecutionsOnce() error = %v", err)
	}
	r1, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root1.RootExecutionID)
	r2, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root2.RootExecutionID)
	if r1.Status != execution.RootSucceeded || r2.Status != execution.RootSucceeded {
		t.Fatalf("recovered roots: root1=%+v root2=%+v, want both Succeeded", r1, r2)
	}
	if r1.ShardID != shardID || r2.ShardID != shardID {
		t.Fatalf("root shard changed: root1=%d root2=%d want %d", r1.ShardID, r2.ShardID, shardID)
	}
	n1, _ := execution.NewMySQLNodeExecutionRepo().Get(ctx, nodes1[0].NodeExecutionID)
	if n1.DispatchAttempt != 2 || n1.ExecutionToken != 8 || n1.Status != execution.NodeSucceeded {
		t.Fatalf("redispatched node = %+v, want attempt 2 token 8 Succeeded", n1)
	}
	fake.mu.Lock()
	reqs := append([]*pb.TaskReq(nil), fake.reqs...)
	fake.mu.Unlock()
	if len(reqs) != 6 {
		t.Fatalf("RunTask calls = %d, want 6 (3 root1 + 3 root2)", len(reqs))
	}
	for _, r := range reqs {
		if r.GetFencingToken() != 8 || r.GetShardId() != int32(shardID) {
			t.Fatalf("recovery dispatch used wrong token/shard: token=%d shard=%d want 8/%d", r.GetFencingToken(), r.GetShardId(), shardID)
		}
	}
	// Terminal roots are not recovered again.
	before := len(reqs)
	if err := exec.RecoverExecutionsOnce(ctx); err != nil {
		t.Fatalf("second RecoverExecutionsOnce() error = %v", err)
	}
	if fake.runCount() != before {
		t.Fatalf("terminal roots re-executed: RunTask calls %d -> %d", before, fake.runCount())
	}
}

func TestP5MasterCancelGateAndStaleToken(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)
	exec := p5MasterExecutor(conn)
	ctx := context.Background()

	// Create a Pending Root directly through the shared creation transaction,
	// cancel it before Master dispatch, then run Master: no node may dispatch.
	req, err := execution.ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"p5-master-cancel-before-dispatch"}`), execution.TriggerManual)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw() error = %v", err)
	}
	key, err := execution.BuildAPIRequestKey(req)
	if err != nil {
		t.Fatalf("BuildAPIRequestKey() error = %v", err)
	}
	root, _, err := execution.NewRootCreator().CreateRootWithSnapshot(ctx, key, execution.PolicyAllow)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot() error = %v", err)
	}
	ok, err := exec.RequestRootCancel(ctx, root.RootExecutionID, "user cancel before dispatch")
	if err != nil || !ok {
		t.Fatalf("RequestRootCancel() = (%v, %v), want (true, nil)", ok, err)
	}
	canceled, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
	if canceled.Status != execution.RootCanceled {
		t.Fatalf("root = %+v, want Canceled", canceled)
	}
	if err := exec.RunRoot(ctx, root.RootExecutionID); err != nil {
		t.Fatalf("RunRoot(canceled) error = %v", err)
	}
	if fake.runCount() != 0 {
		t.Fatalf("RunTask calls after cancel = %d, want 0", fake.runCount())
	}
	nodes, _ := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, root.RootExecutionID)
	for _, n := range nodes {
		if n.Status != execution.NodeCanceled {
			t.Fatalf("node after cancel = %+v, want Canceled", n)
		}
		if ok, err := execution.NewMySQLNodeExecutionRepo().DispatchNode(ctx, n.NodeExecutionID, 7, "owner-a", "worker-1"); err == nil && ok {
			t.Fatalf("DispatchNode on canceled node %s unexpectedly succeeded", n.NodeExecutionID)
		}
	}

	// Stale fencing token cannot dispatch even if the node were Pending.
	req2, _ := execution.ParseAPIRequestRaw([]byte(`{"task_id":"100","request_id":"p5-master-stale-token"}`), execution.TriggerManual)
	key2, _ := execution.BuildAPIRequestKey(req2)
	root2, _, err := execution.NewRootCreator().CreateRootWithSnapshot(ctx, key2, execution.PolicyAllow)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot(2) error = %v", err)
	}
	nodes2, _ := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, root2.RootExecutionID)
	if ok, err := execution.NewMySQLNodeExecutionRepo().DispatchNode(ctx, nodes2[0].NodeExecutionID, 6, "old-owner", "old-worker"); !errors.Is(err, execution.ErrStaleFencingToken) && (err == nil && ok) {
		t.Fatalf("DispatchNode(stale token 6, current 7) = (%v, %v), want stale rejection", ok, err)
	}
}
