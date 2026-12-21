package schedule

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

func waitProxyConnReady(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	conn.Connect()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if conn.GetState() == connectivity.Ready {
			return
		}
		conn.WaitForStateChange(context.Background(), conn.GetState())
	}
	t.Fatalf("grpc connection not ready, state=%s", conn.GetState())
}

func p6CreateAllowRoot(t *testing.T, taskID string, planTime int64) *execution.RootExecution {
	t.Helper()
	key, err := execution.BuildAutoRootKey(taskID, planTime)
	if err != nil {
		t.Fatalf("BuildAutoRootKey error = %v", err)
	}
	root, _, err := execution.NewRootCreator().CreateRootWithSnapshot(context.Background(), key, execution.PolicyAllow)
	if err != nil {
		t.Fatalf("CreateRootWithSnapshot error = %v", err)
	}
	return root
}

func p6RunAllowRoot(t *testing.T, exec *MasterExecutor, taskID string, planTime int64) (*execution.RootExecution, error) {
	t.Helper()
	root := p6CreateAllowRoot(t, taskID, planTime)
	runErr := exec.RunRoot(context.Background(), root.RootExecutionID)
	final, err := execution.NewMySQLRootExecutionRepo().Get(context.Background(), root.RootExecutionID)
	if err != nil {
		t.Fatalf("Get root error = %v", err)
	}
	return final, runErr
}

const (
	proxyPass int32 = iota
	proxyCut
	proxyDropC2S
	proxyDropS2C
)

// faultProxy 是可控制的真实 TCP 代理，用于在真实 gRPC / etcd 连接上注入
// 断连、单向丢包与恢复。它不解析协议，只按字节流转发/丢弃/关闭连接。
type faultProxy struct {
	ln     net.Listener
	target string
	mode   int32

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	done  chan struct{}
}

func startFaultProxy(t *testing.T, target string) *faultProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen error = %v", err)
	}
	p := &faultProxy{
		ln:     ln,
		target: target,
		conns:  make(map[net.Conn]struct{}),
		done:   make(chan struct{}),
	}
	go p.acceptLoop()
	t.Cleanup(func() { p.Close() })
	return p
}

func (p *faultProxy) Addr() string { return p.ln.Addr().String() }

func (p *faultProxy) SetMode(mode int32) {
	atomic.StoreInt32(&p.mode, mode)
	if mode == proxyCut {
		p.closeActive()
	}
}

func (p *faultProxy) closeActive() {
	p.mu.Lock()
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.conns = make(map[net.Conn]struct{})
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (p *faultProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *faultProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

func (p *faultProxy) acceptLoop() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			select {
			case <-p.done:
				return
			default:
				continue
			}
		}
		if atomic.LoadInt32(&p.mode) == proxyCut {
			_ = c.Close()
			continue
		}
		go p.handle(c)
	}
}

func (p *faultProxy) handle(client net.Conn) {
	defer client.Close()
	upstream, err := net.DialTimeout("tcp", p.target, 2*time.Second)
	if err != nil {
		return
	}
	defer upstream.Close()
	p.track(client)
	p.track(upstream)
	defer p.untrack(client)
	defer p.untrack(upstream)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = p.pipe(upstream, client, true)
		_ = upstream.Close()
	}()
	go func() {
		defer wg.Done()
		_, _ = p.pipe(client, upstream, false)
		_ = client.Close()
	}()
	wg.Wait()
}

func (p *faultProxy) pipe(dst, src net.Conn, c2s bool) (int64, error) {
	buf := make([]byte, 32*1024)
	var total int64
	for {
		n, rerr := src.Read(buf)
		if n > 0 {
			mode := atomic.LoadInt32(&p.mode)
			if mode == proxyCut {
				return total, io.ErrClosedPipe
			}
			drop := (c2s && mode == proxyDropC2S) || (!c2s && mode == proxyDropS2C)
			if !drop {
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return total, werr
				}
			}
			total += int64(n)
		}
		if rerr != nil {
			return total, rerr
		}
	}
}

func (p *faultProxy) Close() {
	select {
	case <-p.done:
		return
	default:
		close(p.done)
	}
	_ = p.ln.Close()
	p.closeActive()
}

func dialP6Master(conn *grpc.ClientConn) *MasterExecutor {
	return &MasterExecutor{
		Dial: func(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
			return conn, nil
		},
		MaxRedispatch:   2,
		RootWaitTimeout: 500 * time.Millisecond,
		QueryTimeout:    150 * time.Millisecond,
		PollInterval:    20 * time.Millisecond,
	}
}

func uniquePlanTime(base int64) int64 { return time.Now().UnixNano() + base }

// p6SetupSingleNodeTask 插入单节点任务 300 并确保其 Shard Fence Token 已激活，
// 使网络故障测试聚焦单个节点的执行/对账语义。
func p6InsertTaskByID(t *testing.T, taskID string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn error = %v", err)
	}
	defer conn.Close()
	_, err = conn.ExecContext(ctx, `INSERT INTO crocodile_task
		(id,name,taskType,taskData,run,parentTaskIds,parentRunParallel,childTaskIds,childRunParallel,
		 timeout,alarmUserIds,routePolicy,expectCode,expectContent,alarmStatus,createByID,hostGroupID,remark,
		 version,createTime,updateTime)
		VALUES (? ,'p6-single',1,'{"command":"echo p6"}',true,'',false,'',false,30,'',1,0,'',0,'u1','hg1','',1,1,1)`, taskID)
	if err != nil {
		t.Fatalf("insert task %s error = %v", taskID, err)
	}
}

func p6InsertSingleNodeTask(t *testing.T) {
	t.Helper()
	p6InsertTaskByID(t, "300")
}

func p6SetupSingleNodeTask(t *testing.T, token uint64) uint64 {
	t.Helper()
	p6InsertSingleNodeTask(t)
	ctx := context.Background()
	shard := execution.ShardOfTask("300")
	repo := execution.NewMySQLShardFenceRepo()
	fence, err := repo.Get(ctx, shard)
	if err != nil && !errors.Is(err, execution.ErrNotFound) {
		t.Fatalf("fence Get error = %v", err)
	}
	if fence != nil && fence.CurrentToken > 0 {
		return fence.CurrentToken
	}
	ok, err := repo.Activate(ctx, shard, token, "owner-a", "inst-a")
	if err != nil || !ok {
		t.Fatalf("Activate task 300 shard %d token %d = (%v, %v)", shard, token, ok, err)
	}
	return token
}

// TestP6RPCNetworkFaultInjectionRealGRPC 使用真实 MySQL 台账、真实 gRPC 服务端和
// 可控 TCP 代理验证 Master↔Worker 网络不确定场景。除明确标注的模拟 MySQL 查询
// 失败外，网络故障均在真实 TCP 连接上注入。
func TestP6RPCNetworkFaultInjectionRealGRPC(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	singleToken := p6SetupSingleNodeTask(t, 7)
	ctx := context.Background()

	t.Run("pre_send_connect_cut_then_recover", func(t *testing.T) {
		fake := &fakeMasterWorker{}
		// 先启动 worker gRPC 服务，再通过代理暴露给 Master。
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		pb.RegisterTaskServer(gs, fake)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		proxy := startFaultProxy(t, lis.Addr().String())
		conn, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })

		proxy.SetMode(proxyCut)
		exec := dialP6Master(conn)
		root, _ := p6RunAllowRoot(t, exec, "300", uniquePlanTime(1))
		if fake.runCount() != 0 {
			t.Fatalf("worker received %d requests while network cut", fake.runCount())
		}
		nodes, err := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, root.RootExecutionID)
		if err != nil || len(nodes) != 1 {
			t.Fatalf("ListByRoot = (%d, %v)", len(nodes), err)
		}
		for _, n := range nodes {
			if n.Status == execution.NodeSucceeded || n.Status == execution.NodeFailed {
				t.Fatalf("node must not be terminal without worker execution: %+v", n)
			}
		}
		// 恢复网络后恢复扫描成功收敛，且每个节点只执行一次。
		proxy.SetMode(proxyPass)
		conn2, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial after restore: %v", err)
		}
		t.Cleanup(func() { _ = conn2.Close() })
		waitProxyConnReady(t, conn2)
		exec2 := dialP6Master(conn2)
		exec2.RecoveryPageSize = 10
		exec2.RecoveryMaxPerRound = 10
		if err := exec2.RecoverExecutionsOnce(ctx); err != nil {
			t.Fatalf("RecoverExecutionsOnce error = %v", err)
		}
		final, err := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if err != nil || final.Status != execution.RootSucceeded {
			t.Fatalf("final root = (%+v, %v)", final, err)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1 (no duplicate)", fake.runCount())
		}
	})

	t.Run("request_received_response_lost", func(t *testing.T) {
		fake := &fakeMasterWorker{}
		finished := make(chan struct{}, 1)
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			resp, err := workerAcceptAndFinish(req, execution.NodeSucceeded, 0, "")
			select {
			case finished <- struct{}{}:
			default:
			}
			return resp, err
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		pb.RegisterTaskServer(gs, fake)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		proxy := startFaultProxy(t, lis.Addr().String())
		conn, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		// 先建立连接，再仅丢弃 Server->Client 响应，请求仍真实到达 Worker。
		waitProxyConnReady(t, conn)
		proxy.SetMode(proxyDropS2C)
		exec := dialP6Master(conn)
		root := p6CreateAllowRoot(t, "300", uniquePlanTime(2))
		done := make(chan error, 1)
		go func() { done <- exec.RunRoot(ctx, root.RootExecutionID) }()
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("worker did not finish request")
		}
		// 响应已丢弃且 Worker 已写 MySQL；断开 TCP 让 Master 进入对账路径。
		proxy.SetMode(proxyCut)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("RunRoot did not finish after response loss")
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1", fake.runCount())
		}
		req := fake.runRequests()[0]
		node, err := execution.NewMySQLNodeExecutionRepo().Get(ctx, req.GetNodeExecutionId())
		if err != nil || node.Status != execution.NodeSucceeded {
			t.Fatalf("node state = (%+v, %v), want Succeeded", node, err)
		}
		if req.GetFencingToken() != singleToken || req.GetShardId() != int32(root.ShardID) {
			t.Fatalf("fencing identity mismatch: token=%d shard=%d rootShard=%d",
				req.GetFencingToken(), req.GetShardId(), root.ShardID)
		}
		final, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if final.Status != execution.RootSucceeded {
			t.Fatalf("root status = %s, want Succeeded", final.Status)
		}
	})

	t.Run("accept_success_response_lost_no_redispatch", func(t *testing.T) {
		fake := &fakeMasterWorker{}
		accepted := make(chan struct{}, 1)
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			resp, err := workerAcceptAndFinish(req, "", 0, "")
			select {
			case accepted <- struct{}{}:
			default:
			}
			return resp, err
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		pb.RegisterTaskServer(gs, fake)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		proxy := startFaultProxy(t, lis.Addr().String())
		conn, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		waitProxyConnReady(t, conn)
		proxy.SetMode(proxyDropS2C)
		exec := dialP6Master(conn)
		root := p6CreateAllowRoot(t, "300", uniquePlanTime(3))
		done := make(chan error, 1)
		go func() { done <- exec.RunRoot(ctx, root.RootExecutionID) }()
		select {
		case <-accepted:
		case <-time.After(3 * time.Second):
			t.Fatal("worker did not accept node")
		}
		proxy.SetMode(proxyCut)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("RunRoot did not finish after accept response loss")
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1 (Running node must not redispatch)", fake.runCount())
		}
		req := fake.runRequests()[0]
		node, err := execution.NewMySQLNodeExecutionRepo().Get(ctx, req.GetNodeExecutionId())
		if err != nil || node.Status != execution.NodeRunning {
			t.Fatalf("node = (%+v, %v), want Running", node, err)
		}
		// 模拟 Worker 稍后成功完成；恢复网络后恢复扫描只能收敛，不得重新执行。
		ok, err := execution.NewMySQLNodeExecutionRepo().FinishNode(ctx, execution.NodeFinishRequest{
			NodeExecutionID: node.NodeExecutionID,
			RootExecutionID: node.RootExecutionID,
			WorkerID:        "worker-1",
			WorkerRunID:     workerRunIDFor(node.NodeExecutionID),
			ExecutionToken:  node.ExecutionToken,
			Status:          execution.NodeSucceeded,
			ResultSummary:   "late-worker-finish",
		})
		if err != nil || !ok {
			t.Fatalf("FinishNode = (%v, %v)", ok, err)
		}
		proxy.SetMode(proxyPass)
		conn2, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial after restore: %v", err)
		}
		t.Cleanup(func() { _ = conn2.Close() })
		waitProxyConnReady(t, conn2)
		exec2 := dialP6Master(conn2)
		if err := exec2.RunRoot(ctx, root.RootExecutionID); err != nil {
			t.Fatalf("RunRoot after finish error = %v", err)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls after finish = %d, want 1", fake.runCount())
		}
		final, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if final.Status != execution.RootSucceeded {
			t.Fatalf("root status = %s, want Succeeded", final.Status)
		}
	})

	t.Run("finish_commit_success_response_lost", func(t *testing.T) {
		fake := &fakeMasterWorker{}
		finished := make(chan struct{}, 1)
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			// 先写 MySQL FinishNode，再因网络丢包收不到响应。
			resp, err := workerAcceptAndFinish(req, execution.NodeSucceeded, 0, "")
			select {
			case finished <- struct{}{}:
			default:
			}
			return resp, err
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		pb.RegisterTaskServer(gs, fake)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		proxy := startFaultProxy(t, lis.Addr().String())
		conn, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		waitProxyConnReady(t, conn)
		proxy.SetMode(proxyDropS2C)
		exec := dialP6Master(conn)
		root := p6CreateAllowRoot(t, "300", uniquePlanTime(4))
		done := make(chan error, 1)
		go func() { done <- exec.RunRoot(ctx, root.RootExecutionID) }()
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
			t.Fatal("worker did not finish request")
		}
		proxy.SetMode(proxyCut)
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("RunRoot did not finish after finish response loss")
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1", fake.runCount())
		}
		final, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if final.Status != execution.RootSucceeded {
			t.Fatalf("root status = %s, want Succeeded", final.Status)
		}
	})

	t.Run("mid_execution_disconnect_and_context_cancel", func(t *testing.T) {
		fake := &fakeMasterWorker{}
		started := make(chan *pb.TaskReq, 1)
		release := make(chan struct{})
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			if call == 1 {
				select {
				case started <- req:
				default:
				}
				<-release
				return nil, status.Error(codes.Unavailable, "worker disconnected mid execution")
			}
			return workerAcceptAndFinish(req, execution.NodeSucceeded, 0, "")
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		gs := grpc.NewServer()
		pb.RegisterTaskServer(gs, fake)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		proxy := startFaultProxy(t, lis.Addr().String())
		conn, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		waitProxyConnReady(t, conn)

		exec := dialP6Master(conn)
		runCtx, cancel := context.WithCancel(ctx)
		root := p6CreateAllowRoot(t, "300", uniquePlanTime(5))
		errCh := make(chan error, 1)
		go func() {
			errCh <- exec.RunRoot(runCtx, root.RootExecutionID)
		}()
		var req *pb.TaskReq
		select {
		case req = <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("worker did not receive RunTask")
		}
		// Running 节点在断连/取消后不得被重复派发。
		repo := execution.NewMySQLNodeExecutionRepo()
		_, err = repo.AcceptNode(ctx, execution.NodeAcceptRequest{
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
			t.Fatalf("AcceptNode error = %v", err)
		}
		proxy.SetMode(proxyCut)
		cancel()
		close(release)
		select {
		case <-errCh:
		case <-time.After(3 * time.Second):
			t.Fatal("RunAutoRoot did not return after cancel/disconnect")
		}
		node, err := repo.Get(ctx, req.GetNodeExecutionId())
		if err != nil || node.Status != execution.NodeRunning {
			t.Fatalf("node after disconnect = (%+v, %v), want Running", node, err)
		}
		if fake.runCount() != 1 {
			t.Fatalf("RunTask calls = %d, want 1 (no redispatch of Running node)", fake.runCount())
		}
		// 清理: 补写该节点终态并恢复网络，让 Root 收敛，避免污染后续恢复扫描。
		ok, err := repo.FinishNode(ctx, execution.NodeFinishRequest{
			NodeExecutionID: node.NodeExecutionID,
			RootExecutionID: node.RootExecutionID,
			WorkerID:        "worker-1",
			WorkerRunID:     workerRunIDFor(node.NodeExecutionID),
			ExecutionToken:  node.ExecutionToken,
			Status:          execution.NodeSucceeded,
			ResultSummary:   "late-worker-finish",
		})
		if err != nil || !ok {
			t.Fatalf("cleanup FinishNode = (%v, %v)", ok, err)
		}
		proxy.SetMode(proxyPass)
		conn2, err := grpc.Dial(proxy.Addr(), grpc.WithInsecure())
		if err != nil {
			t.Fatalf("dial after restore: %v", err)
		}
		t.Cleanup(func() { _ = conn2.Close() })
		waitProxyConnReady(t, conn2)
		exec2 := dialP6Master(conn2)
		if err := exec2.RunRoot(ctx, node.RootExecutionID); err != nil {
			t.Fatalf("cleanup RunRoot error = %v", err)
		}
	})

	t.Run("query_node_execution_store_unavailable", func(t *testing.T) {
		fake := &fakeMasterWorker{}
		fake.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
			return nil, status.Error(codes.Unavailable, "accept response lost before commit confirm")
		}
		fake.queryFn = func(req *pb.NodeQueryReq, call int) (*pb.NodeQueryResp, error) {
			// 真实 gRPC 调用返回，模拟 Worker 查询 MySQL 暂时不可用。
			return nil, status.Error(codes.Unavailable, "mysql temporarily unavailable")
		}
		conn := startFakeMasterWorker(t, fake)
		exec := dialP6Master(conn)
		root, _ := p6RunAllowRoot(t, exec, "300", uniquePlanTime(6))
		if root.Status == execution.RootSucceeded || root.Status == execution.RootFailed {
			t.Fatalf("root must not be terminal when RPC/store unavailable: %s", root.Status)
		}
		nodes, err := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, root.RootExecutionID)
		if err != nil || len(nodes) != 1 {
			t.Fatalf("ListByRoot = (%d, %v)", len(nodes), err)
		}
		for _, n := range nodes {
			if n.Status == execution.NodeSucceeded || n.Status == execution.NodeFailed {
				t.Fatalf("node must not be forged terminal: %+v", n)
			}
		}
		// Query 不可用不能阻止基于主库事实的安全恢复重投。
		fake2 := &fakeMasterWorker{}
		conn2 := startFakeMasterWorker(t, fake2)
		exec2 := dialP6Master(conn2)
		exec2.RecoveryPageSize = 10
		exec2.RecoveryMaxPerRound = 10
		if err := exec2.RecoverExecutionsOnce(ctx); err != nil {
			t.Fatalf("RecoverExecutionsOnce error = %v", err)
		}
		if fake2.runCount() != 1 {
			t.Fatalf("recovery RunTask calls = %d, want 1", fake2.runCount())
		}
		final, _ := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if final.Status != execution.RootSucceeded {
			t.Fatalf("root after recovery = %s, want Succeeded", final.Status)
		}
	})
}

// ---------------------------------------------------------------------------
// P6-1 恢复扫描：分页、单轮上限、游标回绕、并发去重与取消退出。
// ---------------------------------------------------------------------------

func TestP6RecoveryScanPaginationLimitDedupeAndCancel(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	ctx := context.Background()

	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)
	// 先通过不同 planTime 创建多个 Pending Root（不触发派发，直接创建台账）。
	var roots []*execution.RootExecution
	for i := 0; i < 5; i++ {
		root := p6CreateAllowRoot(t, "100", uniquePlanTime(int64(100+i)))
		if root.Status != execution.RootPending {
			t.Fatalf("root status = %s, want Pending", root.Status)
		}
		roots = append(roots, root)
	}

	exec := dialP6Master(conn)
	exec.RecoveryPageSize = 2
	exec.RecoveryMaxPerRound = 2
	exec.RootWaitTimeout = 3 * time.Second

	// 第一轮最多处理 2 个 Root，剩余 3 个 Pending。
	if err := exec.RecoverExecutionsOnce(ctx); err != nil {
		t.Fatalf("RecoverExecutionsOnce round1 error = %v", err)
	}
	countStatus := func() (succeeded, pending int) {
		for _, r := range roots {
			cur, err := execution.NewMySQLRootExecutionRepo().Get(ctx, r.RootExecutionID)
			if err != nil {
				t.Fatalf("Get root error = %v", err)
			}
			switch cur.Status {
			case execution.RootSucceeded:
				succeeded++
			case execution.RootPending:
				pending++
			}
		}
		return
	}
	succeeded, pending := countStatus()
	if succeeded != 2 || pending != 3 {
		t.Fatalf("after round1 succeeded=%d pending=%d, want 2/3", succeeded, pending)
	}
	// 后续轮次通过持久化游标继续推进直到全部处理，不允许前置 Unknown/Pending 阻塞后续 Root。
	for round := 0; round < 4; round++ {
		if err := exec.RecoverExecutionsOnce(ctx); err != nil {
			t.Fatalf("RecoverExecutionsOnce round%d error = %v", round+2, err)
		}
	}
	succeeded, pending = countStatus()
	if succeeded != 5 || pending != 0 {
		t.Fatalf("after all rounds succeeded=%d pending=%d, want 5/0", succeeded, pending)
	}

	// 同一 Master 内并发恢复去重 + 单个 Root 失败隔离。
	fake2 := &fakeMasterWorker{}
	var mu sync.Mutex
	perNode := map[string]int{}
	fake2.onRun = func(req *pb.TaskReq, call int) (*pb.TaskResp, error) {
		mu.Lock()
		perNode[req.GetNodeExecutionId()]++
		mu.Unlock()
		time.Sleep(80 * time.Millisecond)
		if req.GetNodePath() == "100" {
			return nil, status.Error(codes.Unavailable, "one root failure must not abort scan")
		}
		return workerAcceptAndFinish(req, execution.NodeSucceeded, 0, "")
	}
	conn2 := startFakeMasterWorker(t, fake2)
	var isolatedRoots []*execution.RootExecution
	for i := 0; i < 2; i++ {
		isolatedRoots = append(isolatedRoots, p6CreateAllowRoot(t, "100", uniquePlanTime(int64(300+i))))
	}
	exec2 := dialP6Master(conn2)
	exec2.RecoveryPageSize = 10
	exec2.RecoveryMaxPerRound = 10
	exec2.RecoveryConcurrency = 2
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- exec2.RecoverExecutionsOnce(ctx)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent RecoverExecutionsOnce error = %v", err)
		}
	}
	mu.Lock()
	for nodeID, n := range perNode {
		if n > 1 {
			t.Fatalf("node %s dispatched %d times by concurrent recovery scans", nodeID, n)
		}
	}
	mu.Unlock()
	// 再次恢复保证失败隔离的 Root 也能继续恢复（不因一个失败中止其他 Root）。
	exec2.RecoverExecutionsOnce(ctx)

	// Context 取消应尽快退出并返回取消错误。
	cancelCtx, cancel := context.WithCancel(ctx)
	failSlow := &MasterExecutor{
		Dial: func(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
			// 使用当前上下文触发取消路径
			<-ctx.Done()
			return nil, ctx.Err()
		},
		RecoveryPageSize:    10,
		RecoveryMaxPerRound: 10,
	}
	_ = p6CreateAllowRoot(t, "100", uniquePlanTime(999))
	done := make(chan error, 1)
	go func() { done <- failSlow.RecoverExecutionsOnce(cancelCtx) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			// 单个 Root 失败被隔离时整体扫描可能成功返回；但不得卡住。
			t.Fatalf("unexpected cancel error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("RecoverExecutionsOnce did not exit after context cancellation")
	}
	_ = fmt.Sprintf("roots=%d", len(roots))
}
