package schedule

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"go.uber.org/zap"
)

const (
	// defaultWorkerLeaseTTL 是 Worker 接受任务后的默认租约时间。
	defaultWorkerLeaseTTL = 30 * time.Second
	// defaultCancelWaitTimeout 是 CancelExecution 等待本机执行器确认终止的上限。
	// 超时后保持 Running + cancel_requested=1，由租约过期转 Unknown，不伪造 Canceled。
	defaultCancelWaitTimeout = 5 * time.Second
	// resultSummaryLimit 是写入台账 result_summary 的输出截断上限。
	resultSummaryLimit = 64 * 1024
)

// workerExecutionStore 是 Worker 执行协议依赖的共享台账能力集合，
// 生产实现为 *execution.MySQLNodeExecutionRepo；测试可注入包装实现验证边界。
type workerExecutionStore interface {
	AcceptNode(ctx context.Context, req execution.NodeAcceptRequest) (execution.AcceptDecision, error)
	ResolveAcceptCommit(ctx context.Context, req execution.NodeAcceptRequest) (execution.AcceptDecision, error)
	Get(ctx context.Context, nodeExecutionID string) (*execution.NodeExecution, error)
	FinishNode(ctx context.Context, req execution.NodeFinishRequest) (bool, error)
	RenewNodeLease(ctx context.Context, nodeExecutionID, workerID, workerRunID string, token uint64, leaseExpireAt int64) (bool, error)
	CancelNodeExecution(ctx context.Context, req execution.NodeCancelRequest) (execution.NodeCancelResult, error)
	MarkWorkerInterrupted(ctx context.Context, workerID, newRunID string) (int64, error)
}

// workerRuntime 保存当前 Worker 进程实例的执行协议上下文。
type workerRuntime struct {
	mu          sync.RWMutex
	workerID    string
	workerRunID string
	leaseTTL    time.Duration
	allowLegacy bool
	store       workerExecutionStore
	spool       *resultSpool
	retryStop   chan struct{}
	ready       bool
}

func (w *workerRuntime) snapshot() (workerID, workerRunID string, ttl time.Duration, allowLegacy bool, store workerExecutionStore, ready bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.workerID, w.workerRunID, w.leaseTTL, w.allowLegacy, w.store, w.ready
}

func (w *workerRuntime) getResultSpool() *resultSpool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.spool
}

func (w *workerRuntime) isReady() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.ready
}

func (w *workerRuntime) stopResultRetryLoop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	stop := w.retryStop
	w.retryStop = nil
	w.mu.Unlock()
	if stop != nil {
		close(stop)
	}
}

func (w *workerRuntime) workerIdentity() (string, string) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.workerID, w.workerRunID
}

var (
	workerRTMu sync.RWMutex
	workerRT   *workerRuntime
	// runningtask 记录本机已接受并正在执行的节点（按 node_execution_id 区分）。
	runningtask = newRunningCache()
)

func getWorkerRuntime() *workerRuntime {
	workerRTMu.RLock()
	defer workerRTMu.RUnlock()
	return workerRT
}

func setWorkerRuntime(rt *workerRuntime) {
	workerRTMu.Lock()
	old := workerRT
	workerRT = rt
	workerRTMu.Unlock()
	if old != nil && old != rt {
		old.stopResultRetryLoop()
	}
}

func newWorkerRunID() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("wr-%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("wr-%d-%s", time.Now().UnixNano(), hex.EncodeToString(buf))
}

func defaultWorkerID(port int) string {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "worker"
	}
	if port <= 0 {
		return hostname
	}
	return fmt.Sprintf("%s:%d", hostname, port)
}

// InitWorker 初始化本机运行任务表、Worker 执行协议运行时、共享台账连接与
// 重启恢复扫描。只在 client 模式启动时调用（core/cmd/client.go）。
func InitWorker() {
	ensureRunningCache()
	initWorkerExecution()
}

// WorkerRuntimeReady 返回 Worker 启动自检（主库可写 + 第五阶段 schema）是否
// 通过，供生产 CLI 在继续注册/接受请求前做 fail-fast 保护。
func WorkerRuntimeReady() bool {
	rt := getWorkerRuntime()
	return rt != nil && rt.isReady()
}

// initWorkerExecution 初始化 Worker 执行协议运行时（生产入口，由 InitWorker 调用）。
func initWorkerExecution() {
	if config.CoreConf == nil {
		setWorkerRuntime(&workerRuntime{workerID: defaultWorkerID(0), workerRunID: newWorkerRunID(), leaseTTL: defaultWorkerLeaseTTL})
		return
	}
	clientConf := config.CoreConf.Client
	workerID := clientConf.WorkerID
	if workerID == "" {
		workerID = defaultWorkerID(clientConf.Port)
	}
	leaseTTL := clientConf.LeaseTTL.Duration
	if leaseTTL <= 0 {
		leaseTTL = defaultWorkerLeaseTTL
	}
	store := workerExecutionStore(execution.NewMySQLNodeExecutionRepo())
	rt := &workerRuntime{
		workerID:    workerID,
		workerRunID: newWorkerRunID(),
		leaseTTL:    leaseTTL,
		allowLegacy: clientConf.AllowLegacyUnidentifiedTask,
		store:       store,
		spool:       newResultSpool(resultSpoolDir(clientConf.ResultSpoolDir)),
	}
	if strings.TrimSpace(clientConf.ResultSpoolDir) == "" ||
		isUnderTempDir(clientConf.ResultSpoolDir) {
		log.Warn("worker result spool uses temporary directory; configure client.resultspooldir to a durable path in production",
			zap.String("result_spool_dir", rt.spool.dir))
	}
	if clientConf.DB.Dsn != "" {
		drive := clientConf.DB.Drivename
		if drive == "" {
			drive = "mysql"
		}
		err := db.NewDb(
			db.Drivename(drive),
			db.Dsn(clientConf.DB.Dsn),
			db.MaxIdleConnection(clientConf.DB.MaxIdle),
			db.MaxOpenConnection(clientConf.DB.MaxConn),
			db.MaxQueryTime(clientConf.DB.MaxQueryTime.Duration),
		)
		if err != nil {
			log.Error("init worker execution db failed; acceptance will fail-closed", zap.Error(err))
		} else {
			checkWorkerStartup(rt)
		}
	} else {
		log.Error("worker execution db dsn is empty; acceptance will fail-closed",
			zap.String("worker_id", workerID))
	}
	setWorkerRuntime(rt)
	if rt.isReady() {
		startWorkerResultRetryLoop(rt)
	}
}

// checkWorkerStartup 执行主库可写自检与重启恢复扫描（设计 9.6 / 10.3）。
func checkWorkerStartup(rt *workerRuntime) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := execution.CheckWritablePrimary(ctx); err != nil {
		log.Error("worker authority db self-check failed; acceptance will fail-closed", zap.Error(err))
	} else if err := execution.VerifyPhase5Schema(ctx); err != nil {
		log.Error("worker phase5 schema self-check failed; acceptance will fail-closed", zap.Error(err))
	} else {
		rt.mu.Lock()
		rt.ready = true
		rt.mu.Unlock()
	}
	affected, err := rt.store.MarkWorkerInterrupted(ctx, rt.workerID, rt.workerRunID)
	if err != nil {
		log.Error("worker restart recovery scan failed", zap.String("worker_id", rt.workerID), zap.Error(err))
	} else if affected > 0 {
		log.Warn("worker restart recovery marked previous running nodes unknown",
			zap.String("worker_id", rt.workerID),
			zap.String("worker_run_id", rt.workerRunID),
			zap.Int64("affected", affected))
	}
	// 主库可用时恢复本地暂存的未完成结果写回（设计 9.6：结果写回失败需本地
	// 暂存并在恢复后按 node execution_token + worker_id 绑定重试）。
	if rt.isReady() {
		replayCtx, replayCancel := context.WithTimeout(context.Background(), 30*time.Second)
		replayWorkerResultSpool(replayCtx, rt, true)
		replayCancel()
	}
}

// runningEntry 表示本机一次已接受的节点执行。唯一键是 node_execution_id，
// 同一 task_id 的不同 Root/NodeExecution 不会互相覆盖或误删。
type runningEntry struct {
	nodeExecutionID string
	rootExecutionID string
	taskID          string
	executionToken  uint64
	workerRunID     string
	cancel          context.CancelFunc
	done            chan struct{}

	mu              sync.Mutex
	cancelRequested bool
}

func (e *runningEntry) markCancelRequested() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	already := e.cancelRequested
	e.cancelRequested = true
	return !already
}

func (e *runningEntry) isCancelRequested() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cancelRequested
}

// runningcache 记录本机已接受且正在执行的节点。
type runningcache struct {
	sync.RWMutex
	running map[string]*runningEntry
}

func newRunningCache() *runningcache {
	return &runningcache{running: make(map[string]*runningEntry)}
}

func ensureRunningCache() *runningcache {
	workerRTMu.Lock()
	defer workerRTMu.Unlock()
	if runningtask == nil {
		runningtask = newRunningCache()
	}
	return runningtask
}

// register 登记本次执行；若同一 node_execution_id 已在运行则返回已有 entry。
func (t *runningcache) register(entry *runningEntry) (*runningEntry, bool) {
	t.Lock()
	defer t.Unlock()
	if t.running == nil {
		t.running = make(map[string]*runningEntry)
	}
	if existing, ok := t.running[entry.nodeExecutionID]; ok {
		return existing, false
	}
	t.running[entry.nodeExecutionID] = entry
	metrics.WorkerRunningTasks.Set(float64(len(t.running)))
	return entry, true
}

// unregister 只删除与本次 entry 指针相同的记录，避免旧执行实例结束误删新实例。
func (t *runningcache) unregister(nodeExecutionID string, entry *runningEntry) {
	t.Lock()
	defer t.Unlock()
	if current, ok := t.running[nodeExecutionID]; ok && current == entry {
		delete(t.running, nodeExecutionID)
	}
	metrics.WorkerRunningTasks.Set(float64(len(t.running)))
}

func (t *runningcache) get(nodeExecutionID string) (*runningEntry, bool) {
	t.RLock()
	defer t.RUnlock()
	entry, ok := t.running[nodeExecutionID]
	return entry, ok
}

// requestCancel 标记取消请求并调用本地 cancel 函数。
func (t *runningcache) requestCancel(nodeExecutionID string) (*runningEntry, bool) {
	entry, ok := t.get(nodeExecutionID)
	if !ok {
		return nil, false
	}
	entry.markCancelRequested()
	entry.cancel()
	return entry, true
}

// GetRunningTasks 返回当前正在运行的任务 ID 列表（保持心跳上报格式兼容）。
func (t *runningcache) GetRunningTasks() []string {
	tasks := []string{}
	t.RLock()
	for _, entry := range t.running {
		tasks = append(tasks, entry.taskID)
	}
	t.RUnlock()
	return tasks
}

// Cancel 按 node_execution_id 取消指定执行（兼容旧调用点）。
func (t *runningcache) Cancel(nodeExecutionID string) {
	t.RLock()
	entry, ok := t.running[nodeExecutionID]
	t.RUnlock()
	if !ok {
		return
	}
	entry.markCancelRequested()
	entry.cancel()
}

// cancelAll 用于进程关闭时取消所有本机执行。
func (t *runningcache) cancelAll() {
	t.RLock()
	entries := make([]*runningEntry, 0, len(t.running))
	for _, entry := range t.running {
		entries = append(entries, entry)
	}
	t.RUnlock()
	for _, entry := range entries {
		entry.cancel()
	}
}
