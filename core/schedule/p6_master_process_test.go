package schedule

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	commonlog "github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/schedule/cluster"
	"google.golang.org/grpc"
)

// lockedBuffer 供子进程 stderr 并发写入与父进程读取使用。
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// p6MasterProc 表示一个真正独立的 Master OS 进程，由测试二进制自举执行
// TestP6HelperMasterProcess。父子进程仅通过 stdin 命令与 stdout 事件行交互。
type p6MasterProc struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	lines  chan string
	done   chan struct{}
	stderr *lockedBuffer

	mu      sync.Mutex
	backlog []string
	waitErr error
	killOne sync.Once
}

func p6HelperEnv(prefix, key, value string) string {
	return prefix + key + "=" + value
}

func startP6MasterProc(t *testing.T, dsn, endpoint, keyPrefix, nodeID, instanceID, taskID string) *p6MasterProc {
	t.Helper()
	return startP6CustomProc(t, "^TestP6HelperMasterProcess$", []string{
		"CROCODILE_P6_HELPER_MODE=master",
		"CROCODILE_P6_DSN=" + dsn,
		"CROCODILE_P6_ETCD_ENDPOINT=" + endpoint,
		"CROCODILE_P6_KEY_PREFIX=" + keyPrefix,
		"CROCODILE_P6_NODE_ID=" + nodeID,
		"CROCODILE_P6_INSTANCE_ID=" + instanceID,
		"CROCODILE_P6_TASK_ID=" + taskID,
	})
}

func startP6CustomProc(t *testing.T, testPattern string, extraEnv []string) *p6MasterProc {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run="+testPattern)
	cmd.Env = append(os.Environ(), extraEnv...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe error = %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe error = %v", err)
	}
	stderr := &lockedBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper process error = %v", err)
	}
	p := &p6MasterProc{
		t:      t,
		cmd:    cmd,
		stdin:  stdin,
		lines:  make(chan string, 256),
		done:   make(chan struct{}),
		stderr: stderr,
	}
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 4096), 1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if strings.HasPrefix(line, "P6 ") {
				p.lines <- line
			}
		}
		close(p.lines)
	}()
	go func() {
		p.waitErr = cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() { p.kill() })
	return p
}

func (p *p6MasterProc) send(cmd string) {
	p.t.Helper()
	if _, err := io.WriteString(p.stdin, cmd+"\n"); err != nil {
		p.t.Fatalf("write helper stdin %q error = %v; stderr=%s", cmd, err, p.stderr.String())
	}
}

func (p *p6MasterProc) waitForPrefixOK(prefix string, timeout time.Duration) (string, bool) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		p.mu.Lock()
		for i, line := range p.backlog {
			if strings.HasPrefix(line, prefix) {
				p.backlog = append(p.backlog[:i], p.backlog[i+1:]...)
				p.mu.Unlock()
				return line, true
			}
		}
		p.mu.Unlock()
		select {
		case line, ok := <-p.lines:
			if !ok {
				return "", false
			}
			if strings.HasPrefix(line, prefix) {
				return line, true
			}
			p.mu.Lock()
			p.backlog = append(p.backlog, line)
			p.mu.Unlock()
		case <-deadline.C:
			return "", false
		}
	}
}

func (p *p6MasterProc) waitForPrefix(prefix string, timeout time.Duration) string {
	p.t.Helper()
	line, ok := p.waitForPrefixOK(prefix, timeout)
	if ok {
		return line
	}
	p.mu.Lock()
	lines := append([]string(nil), p.backlog...)
	p.mu.Unlock()
	p.t.Fatalf("timeout waiting helper line %q; process_done=%v backlog=%v stderr=%s",
		prefix, p.isDone(), lines, p.stderr.String())
	return ""
}

func (p *p6MasterProc) isDone() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// hasPrefixLocked 关闭子进程 stdout 前的快照扫描；仅用于“尚未发生”断言。
func (p *p6MasterProc) hasPrefix(prefix string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.backlog {
		if strings.HasPrefix(l, prefix) {
			return true
		}
	}
	for {
		select {
		case line, ok := <-p.lines:
			if !ok {
				return false
			}
			if strings.HasPrefix(line, prefix) {
				p.backlog = append(p.backlog, line)
				return true
			}
			p.backlog = append(p.backlog, line)
		default:
			return false
		}
	}
}

func (p *p6MasterProc) kill() {
	p.killOne.Do(func() {
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
		}
		<-p.done
	})
}

func (p *p6MasterProc) gracefulExit(timeout time.Duration) {
	p.t.Helper()
	p.send("EXIT")
	select {
	case <-p.done:
		_ = p.stdin.Close()
	case <-time.After(timeout):
		p.kill()
		p.t.Fatalf("helper graceful exit timeout; stderr=%s", p.stderr.String())
	}
}

func p6ParseOwnedLine(t *testing.T, line string) uint64 {
	t.Helper()
	for _, f := range strings.Fields(line) {
		if strings.HasPrefix(f, "token=") {
			v, err := strconv.ParseUint(strings.TrimPrefix(f, "token="), 10, 64)
			if err != nil {
				t.Fatalf("parse token from %q error = %v", line, err)
			}
			return v
		}
	}
	t.Fatalf("no token field in %q", line)
	return 0
}

func p6HelperErrKind(err error) string {
	if err == nil {
		return "nil"
	}
	switch {
	case errors.Is(err, execution.ErrStaleFencingToken):
		return "stale_fencing_token"
	case errors.Is(err, execution.ErrTokenNotActive):
		return "token_not_active"
	case errors.Is(err, execution.ErrNotFound):
		return "not_found"
	default:
		return "other"
	}
}

// TestP6HelperMasterProcess 是独立 Master 子进程入口；普通测试运行会跳过。
func TestP6HelperMasterProcess(t *testing.T) {
	if os.Getenv("CROCODILE_P6_HELPER_MODE") != "master" {
		t.Skip("P6 helper process only")
	}
	runP6MasterHelperProcess(t)
}

func runP6MasterHelperProcess(t *testing.T) {
	dsn := os.Getenv("CROCODILE_P6_DSN")
	endpoint := os.Getenv("CROCODILE_P6_ETCD_ENDPOINT")
	keyPrefix := os.Getenv("CROCODILE_P6_KEY_PREFIX")
	nodeID := os.Getenv("CROCODILE_P6_NODE_ID")
	instanceID := os.Getenv("CROCODILE_P6_INSTANCE_ID")
	taskID := os.Getenv("CROCODILE_P6_TASK_ID")
	if dsn == "" || endpoint == "" || keyPrefix == "" || nodeID == "" || instanceID == "" || taskID == "" {
		t.Fatalf("missing P6 helper env")
	}
	if err := commonlog.InitLog(commonlog.Level("error")); err != nil {
		t.Fatalf("InitLog error = %v", err)
	}
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(dsn),
		db.MaxIdleConnection(4),
		db.MaxOpenConnection(12),
	); err != nil {
		t.Fatalf("db.NewDb error = %v", err)
	}
	clusterCfg := cluster.Config{
		Endpoints:   []string{endpoint},
		DialTimeout: 3000,
		LeaseTTL:    3000,
		KeyPrefix:   keyPrefix,
	}
	coord, err := cluster.NewEtcdCoordinator(clusterCfg)
	if err != nil {
		t.Fatalf("NewEtcdCoordinator error = %v", err)
	}
	member := cluster.Member{NodeID: nodeID, InstanceID: instanceID, StartUnix: time.Now().Unix()}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err = coord.Register(ctx, member)
	cancel()
	if err != nil {
		t.Fatalf("Register error = %v", err)
	}
	snapCtx, snapCancel := context.WithTimeout(context.Background(), 5*time.Second)
	snap, err := coord.Snapshot(snapCtx)
	snapCancel()
	if err != nil {
		t.Fatalf("Snapshot error = %v", err)
	}
	s := newTestSchedule()
	cfg := ownConfig{
		nodeID:       nodeID,
		instanceID:   instanceID,
		shardCount:   256,
		nodeVirtuals: 100,
		source:       newFakeSource(taskID),
		fenceRepo:    execution.NewMySQLShardFenceRepo(),
		coordFactory: func() (cluster.Coordinator, error) {
			c := cluster.Config{
				Endpoints:   []string{endpoint},
				DialTimeout: 3000,
				LeaseTTL:    3000,
				KeyPrefix:   keyPrefix,
			}
			return cluster.NewEtcdCoordinator(c)
		},
		resignTimeout: 500 * time.Millisecond,
	}
	m := newOwnershipManager(s, cfg, coord, snap)
	s.own = m
	m.Start()
	Cron2 = s
	shard, _ := s.own.shardOfTask(taskID)
	fmt.Printf("P6 STARTED shard=%d node=%s instance=%s\n", shard, nodeID, instanceID)

	stopMonitor := make(chan struct{})
	var monitorWG sync.WaitGroup
	monitorWG.Add(1)
	go func() {
		defer monitorWG.Done()
		repo := execution.NewMySQLShardFenceRepo()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		var lastOwned bool
		var lastToken uint64
		var lastDebug time.Time
		for {
			select {
			case <-stopMonitor:
				return
			case <-ticker.C:
			}
			owned := s.own.isOwnedShard(taskID)
			var tok uint64
			if owned || time.Since(lastDebug) >= time.Second {
				fctx, fcancel := context.WithTimeout(context.Background(), 2*time.Second)
				fence, ferr := repo.Get(fctx, shard)
				fcancel()
				if ferr == nil && fence != nil {
					tok = fence.CurrentToken
				}
			}
			if owned && tok > 0 && (!lastOwned || tok != lastToken) {
				fmt.Printf("P6 OWNED shard=%d token=%d instance=%s\n", shard, tok, instanceID)
			}
			if !owned && lastOwned {
				fmt.Printf("P6 LOST shard=%d instance=%s\n", shard, instanceID)
			}
			if !owned && tok > 0 && time.Since(lastDebug) >= time.Second {
				lastDebug = time.Now()
				ins := s.own.inspect(shard)
				fmt.Printf("P6 DEBUG state=%d leadership=%v desired=%v stage=%d attempt=%d epoch=%d paused=%v gen=%d fence=%d activeCampaign=%d activeFence=%d\n",
					ins.state, ins.leadership, ins.desired, ins.stage, ins.loadAttempt, ins.epoch, ins.paused, ins.sessionGen, tok, ins.activeCampaign, ins.activeFence)
			}
			lastOwned = owned
			lastToken = tok
		}
	}()

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 4096), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case line == "EXIT":
			close(stopMonitor)
			monitorWG.Wait()
			s.Shutdown()
			fmt.Println("P6 BYE")
			return
		case line == "STATUS":
			fmt.Printf("P6 STATUS owned=%v instance=%s\n", s.own.isOwnedShard(taskID), instanceID)
		case strings.HasPrefix(line, "OLD_OPS "):
			fields := strings.Fields(line)
			if len(fields) != 5 {
				fmt.Printf("P6 OLD_OPS bad_args\n")
				continue
			}
			rootID := fields[2]
			nodeIDArg := fields[3]
			token, _ := strconv.ParseUint(fields[4], 10, 64)
			out := runP6OldTokenOps(rootID, nodeIDArg, token)
			fmt.Println("P6 " + out)
		case strings.HasPrefix(line, "RECOVER "):
			workerAddr := strings.TrimSpace(strings.TrimPrefix(line, "RECOVER "))
			exec := &MasterExecutor{
				Dial: func(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
					return grpc.Dial(workerAddr, grpc.WithInsecure())
				},
				RootWaitTimeout: 20 * time.Second,
				QueryTimeout:    3 * time.Second,
				PollInterval:    100 * time.Millisecond,
			}
			rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
			rerr := exec.RecoverExecutionsOnce(rctx)
			rcancel()
			fmt.Printf("P6 RECOVER_DONE err=%s\n", p6HelperErrKind(rerr))
		case strings.HasPrefix(line, "RUN_ROOT "):
			fields := strings.Fields(line)
			if len(fields) != 3 {
				fmt.Printf("P6 RUN_ROOT bad_args\n")
				continue
			}
			rootID := fields[1]
			workerAddr := fields[2]
			exec := &MasterExecutor{
				Dial: func(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
					return grpc.Dial(workerAddr, grpc.WithInsecure())
				},
				RootWaitTimeout: 60 * time.Second,
				QueryTimeout:    5 * time.Second,
				PollInterval:    100 * time.Millisecond,
			}
			go func() {
				fmt.Printf("P6 RUN_STARTED root=%s\n", rootID)
				rerr := exec.RunRoot(context.Background(), rootID)
				fmt.Printf("P6 RUN_DONE root=%s err=%s\n", rootID, p6HelperErrKind(rerr))
			}()
		}
	}
	close(stopMonitor)
	monitorWG.Wait()
	s.Shutdown()
}

func runP6OldTokenOps(rootID, nodeID string, oldToken uint64) string {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nodes := execution.NewMySQLNodeExecutionRepo()
	_, dispatchErr := nodes.DispatchNode(ctx, nodeID, oldToken, "stale-master", "worker-1")
	_, redispatchErr := nodes.RedispatchNode(ctx, nodeID, oldToken, "stale-master")
	_, cancelErr := (&MasterExecutor{}).RequestRootCancel(ctx, rootID, "stale-master-cancel")
	finishChanged, finishErr := nodes.FinishNode(ctx, execution.NodeFinishRequest{
		NodeExecutionID: nodeID,
		RootExecutionID: rootID,
		WorkerID:        "stale-worker",
		ExecutionToken:  oldToken,
		Status:          execution.NodeSucceeded,
		ResultSummary:   "stale-finish",
	})
	return fmt.Sprintf("OLD_OPS dispatch=%s redispatch=%s cancel=%s finish_changed=%v finish=%s",
		p6HelperErrKind(dispatchErr),
		p6HelperErrKind(redispatchErr),
		p6HelperErrKind(cancelErr),
		finishChanged,
		p6HelperErrKind(finishErr),
	)
}

// startP6FakeWorker 在父测试进程启动真实 gRPC Worker 服务，供独立 Master 进程
// 通过网络调用。Worker 使用父进程当前 MySQL 台账。
func startP6FakeWorker(t *testing.T) (string, *fakeMasterWorker) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen error = %v", err)
	}
	gs := grpc.NewServer()
	fake := &fakeMasterWorker{}
	pb.RegisterTaskServer(gs, fake)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis.Addr().String(), fake
}

func p6FenceSnapshot(t *testing.T, shard int) execution.ShardFence {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	fence, err := execution.NewMySQLShardFenceRepo().Get(ctx, shard)
	if err != nil {
		t.Fatalf("fence Get(%d) error = %v", shard, err)
	}
	if fence == nil {
		t.Fatalf("fence Get(%d) returned nil", shard)
	}
	return *fence
}

// waitP6StableOwner 等待子进程打印的 OWNED Token 与 MySQL 当前 active fence
// 一致且稳定，避免把竞选/激活重试过程中的中间 Token 当作最终事实。
func waitP6StableOwner(t *testing.T, proc *p6MasterProc, shard int, instance string, timeout time.Duration) (uint64, execution.ShardFence) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if line, ok := proc.waitForPrefixOK("P6 OWNED", 250*time.Millisecond); ok {
			tok := p6ParseOwnedLine(t, line)
			if !strings.Contains(line, "instance="+instance) {
				continue
			}
			fence := p6FenceSnapshot(t, shard)
			if fence.CurrentToken != tok || fence.OwnerInstance != instance {
				continue
			}
			time.Sleep(150 * time.Millisecond)
			fence2 := p6FenceSnapshot(t, shard)
			if fence2.CurrentToken == tok && fence2.OwnerInstance == instance {
				return tok, fence2
			}
			continue
		}
		// 兼容子进程事件行在竞选重试/事件拥塞时未及时输出的情况：
		// 主动查询 Ownership 状态，并与 MySQL 当前 active Fence 交叉确认。
		proc.send("STATUS")
		line, ok := proc.waitForPrefixOK("P6 STATUS", time.Second)
		if !ok || !strings.Contains(line, "owned=true") || !strings.Contains(line, "instance="+instance) {
			continue
		}
		fence := p6FenceSnapshot(t, shard)
		if fence.CurrentToken == 0 || fence.OwnerInstance != instance {
			continue
		}
		time.Sleep(150 * time.Millisecond)
		fence2 := p6FenceSnapshot(t, shard)
		if fence2.CurrentToken == fence.CurrentToken && fence2.OwnerInstance == instance {
			return fence2.CurrentToken, fence2
		}
	}
	proc.mu.Lock()
	lines := append([]string(nil), proc.backlog...)
	proc.mu.Unlock()
	t.Fatalf("timeout waiting stable owner %s on shard %d; last fence=%+v backlog=%v stderr=%s",
		instance, shard, p6FenceSnapshot(t, shard), lines, proc.stderr.String())
	return 0, execution.ShardFence{}
}

func p6WaitRootStatus(t *testing.T, rootID string, want execution.RootStatus, timeout time.Duration) *execution.RootExecution {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		root, err := execution.NewMySQLRootExecutionRepo().Get(ctx, rootID)
		cancel()
		if err == nil && root != nil && root.Status == want {
			return root
		}
		if time.Now().After(deadline) {
			t.Fatalf("root %s status not %s in %v; last=%+v err=%v", rootID, want, timeout, root, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func p6RootNode(t *testing.T, rootID string) execution.NodeExecution {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	nodes, err := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, rootID)
	if err != nil {
		t.Fatalf("ListByRoot error = %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("expected 1 node, got %d", len(nodes))
	}
	return nodes[0]
}

// TestP6DualMasterRealProcessTakeover 使用两个真正独立的 Master OS 进程、真实
// etcd 与真实 MySQL 验证选主、强制终止接管、网络隔离接管与旧 Token 拒绝。
func TestP6DualMasterRealProcessTakeover(t *testing.T) {
	etcdEndpoints := os.Getenv("CROCODILE_TEST_ETCD_ENDPOINTS")
	if etcdEndpoints == "" {
		t.Skip("CROCODILE_TEST_ETCD_ENDPOINTS is not set; skipping real etcd dual-master test")
	}
	etcdEndpoint := strings.Split(etcdEndpoints, ",")[0]
	dsn := setupWorkerTestDB(t)
	p5CreateMasterLogTable(t)
	p6InsertSingleNodeTask(t)
	workerAddr, _ := startP6FakeWorker(t)
	keyPrefix := fmt.Sprintf("/crocodile-p6-dual-%d", time.Now().UnixNano())
	const masterNodeID = "p6-master-node"
	shard := execution.ShardOfTask("300")

	t.Run("normal_election_and_hard_kill_takeover", func(t *testing.T) {
		procA := startP6MasterProc(t, dsn, etcdEndpoint, keyPrefix, masterNodeID, "inst-A", "300")
		procA.waitForPrefix("P6 STARTED", 10*time.Second)
		tokenA, fenceA := waitP6StableOwner(t, procA, shard, "inst-A", 25*time.Second)
		if tokenA == 0 {
			t.Fatalf("tokenA is zero")
		}
		if fenceA.CurrentToken != tokenA || fenceA.OwnerInstance != "inst-A" {
			t.Fatalf("fence after A = %+v, want token=%d instance=inst-A", fenceA, tokenA)
		}

		// 场景 A：启动 B，B 竞争同一 Shard；A 存活期间 B 不得取得同一 Shard。
		procB := startP6MasterProc(t, dsn, etcdEndpoint, keyPrefix, masterNodeID, "inst-B", "300")
		procB.waitForPrefix("P6 STARTED", 10*time.Second)
		time.Sleep(1500 * time.Millisecond)
		if procB.hasPrefix("P6 OWNED") {
			t.Fatalf("B acquired shard while A alive; stderr=%s", procB.stderr.String())
		}
		fenceOwned := p6FenceSnapshot(t, shard)
		if fenceOwned.CurrentToken != tokenA || fenceOwned.OwnerInstance != "inst-A" {
			t.Fatalf("fence changed while A alive: %+v", fenceOwned)
		}

		// 场景 B：A 正在持有 Shard，创建待恢复 Pending Root，然后直接 SIGKILL A（无 Resign）。
		root := p6CreateAllowRoot(t, "300", time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		if node.Status != execution.NodePending {
			t.Fatalf("node status before kill = %s, want Pending", node.Status)
		}
		procA.kill()

		tokenB, fenceB := waitP6StableOwner(t, procB, shard, "inst-B", 25*time.Second)
		if tokenB <= tokenA {
			t.Fatalf("B token %d is not greater than A token %d", tokenB, tokenA)
		}
		if fenceB.CurrentToken != tokenB || fenceB.OwnerInstance != "inst-B" {
			t.Fatalf("fence after takeover = %+v, want B token=%d", fenceB, tokenB)
		}

		// B 执行真实恢复扫描（通过真实 gRPC 调用父进程 Worker），恢复未完成 Root。
		procB.send("RECOVER " + workerAddr)
		procB.waitForPrefix("P6 RECOVER_DONE", 25*time.Second)
		finalRoot := p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.Status != execution.NodeSucceeded {
			t.Fatalf("node status after B recover = %s, want Succeeded", finalNode.Status)
		}
		if finalNode.ExecutionToken != tokenB {
			t.Fatalf("node execution token = %d, want B token %d", finalNode.ExecutionToken, tokenB)
		}
		if finalNode.DispatchAttempt != 1 {
			t.Fatalf("node dispatch attempt = %d, want 1", finalNode.DispatchAttempt)
		}
		if finalRoot.Status != execution.RootSucceeded {
			t.Fatalf("root final status = %s", finalRoot.Status)
		}
		fenceFinal := p6FenceSnapshot(t, shard)
		if fenceFinal.CurrentToken != tokenB || fenceFinal.OwnerInstance != "inst-B" {
			t.Fatalf("fence overwritten after B recovery: %+v", fenceFinal)
		}
		procB.gracefulExit(5 * time.Second)
	})

	t.Run("network_isolation_takeover_and_stale_token_rejected", func(t *testing.T) {
		proxy := startFaultProxy(t, etcdEndpoint)
		procA := startP6MasterProc(t, dsn, proxy.Addr(), keyPrefix, masterNodeID, "inst-A2", "300")
		procA.waitForPrefix("P6 STARTED", 10*time.Second)
		tokenA, _ := waitP6StableOwner(t, procA, shard, "inst-A2", 25*time.Second)

		// 场景 D：切断 A 与 etcd 的真实网络连接，B 在 Lease 过期后接管。
		procB := startP6MasterProc(t, dsn, etcdEndpoint, keyPrefix, masterNodeID, "inst-B2", "300")
		procB.waitForPrefix("P6 STARTED", 10*time.Second)
		proxy.SetMode(proxyCut)
		tokenB, fenceB := waitP6StableOwner(t, procB, shard, "inst-B2", 30*time.Second)
		if tokenB <= tokenA {
			t.Fatalf("B2 token %d is not greater than A2 token %d", tokenB, tokenA)
		}
		if fenceB.CurrentToken != tokenB || fenceB.OwnerInstance != "inst-B2" {
			t.Fatalf("fence after isolation takeover = %+v, want B2 token=%d", fenceB, tokenB)
		}

		// 恢复 A 的网络，等待 A 完成重连；A 不得重新成为 owner，也不得使用旧 Token。
		proxy.SetMode(proxyPass)
		time.Sleep(5 * time.Second)

		// 场景 C：旧 Master 使用旧 Token 尝试派发/重投/取消/Finish，全部必须被 MySQL Fence 或失权 guard 拒绝。
		root := p6CreateAllowRoot(t, "300", time.Now().UnixNano())
		node := p6RootNode(t, root.RootExecutionID)
		procA.send(fmt.Sprintf("OLD_OPS %d %s %s %d", shard, root.RootExecutionID, node.NodeExecutionID, tokenA))
		oldLine := procA.waitForPrefix("P6 OLD_OPS", 10*time.Second)
		if !strings.Contains(oldLine, "dispatch=stale_fencing_token") {
			t.Fatalf("old token dispatch not rejected as stale: %s", oldLine)
		}
		if !strings.Contains(oldLine, "redispatch=stale_fencing_token") {
			t.Fatalf("old token redispatch not rejected as stale: %s", oldLine)
		}
		if !strings.Contains(oldLine, "cancel=stale_fencing_token") {
			t.Fatalf("old token cancel not rejected as stale: %s", oldLine)
		}
		if !strings.Contains(oldLine, "finish_changed=false") {
			t.Fatalf("old token finish modified state: %s", oldLine)
		}
		// 数据库最终事实：旧 Token 未修改任何状态，owner/token 仍为 B。
		rootAfterOld := p6RootNode(t, root.RootExecutionID)
		if rootAfterOld.Status != execution.NodePending || rootAfterOld.ExecutionToken != 0 {
			t.Fatalf("old token modified node: %+v", rootAfterOld)
		}
		rootRow, err := execution.NewMySQLRootExecutionRepo().Get(context.Background(), root.RootExecutionID)
		if err != nil || rootRow.Status != execution.RootPending {
			t.Fatalf("old token modified root: root=%+v err=%v", rootRow, err)
		}
		fenceStillB := p6FenceSnapshot(t, shard)
		if fenceStillB.CurrentToken != tokenB || fenceStillB.OwnerInstance != "inst-B2" {
			t.Fatalf("old master overwrote fence: %+v", fenceStillB)
		}

		// B 使用新 Token 正常恢复该 Root。
		procB.send("RECOVER " + workerAddr)
		procB.waitForPrefix("P6 RECOVER_DONE", 25*time.Second)
		p6WaitRootStatus(t, root.RootExecutionID, execution.RootSucceeded, 15*time.Second)
		finalNode := p6RootNode(t, root.RootExecutionID)
		if finalNode.ExecutionToken != tokenB || finalNode.DispatchAttempt != 1 {
			t.Fatalf("final node after B2 recover = %+v, want token=%d attempt=1", finalNode, tokenB)
		}
		fenceEnd := p6FenceSnapshot(t, shard)
		if fenceEnd.CurrentToken != tokenB || fenceEnd.OwnerInstance != "inst-B2" {
			t.Fatalf("fence after B2 recovery changed: %+v", fenceEnd)
		}
		procA.gracefulExit(5 * time.Second)
		procB.gracefulExit(5 * time.Second)
	})
}
