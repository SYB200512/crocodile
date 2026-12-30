package schedule

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"go.uber.org/zap"
)

const (
	resultSpoolFileExt          = ".json"
	defaultResultSpoolDirectory = "crocodile-worker-results"
)

var (
	// resultSpoolMaxAttempts 是本地暂存结果自动重试写回的最大尝试次数。
	// 达到上限后记录保留并标记 DeadLettered，产生诊断告警，不自动覆盖/丢弃。
	resultSpoolMaxAttempts = 50
	// resultSpoolRetryInterval 是后台重试循环的轮询间隔。
	resultSpoolRetryInterval = 5 * time.Second
	// resultSpoolBackoffBase / resultSpoolBackoffMax 控制指数退避上限。
	resultSpoolBackoffBase = time.Second
	resultSpoolBackoffMax  = time.Minute
)

// spooledNodeResult 是 Worker 本地暂存的一条最终执行结果（非权威状态）。
// 只有 MySQL 共享台账 FinishNode 确认成功后才会删除；身份字段与执行台账
// 绑定，用于幂等/防覆盖校验。
type spooledNodeResult struct {
	NodeExecutionID  string `json:"node_execution_id"`
	RootExecutionID  string `json:"root_execution_id"`
	WorkerID         string `json:"worker_id"`
	WorkerRunID      string `json:"worker_run_id"`
	ExecutionToken   uint64 `json:"execution_token"`
	Status           string `json:"status"`
	ResultCode       int    `json:"result_code"`
	ResultSummary    string `json:"result_summary"`
	OutputRef        string `json:"output_ref,omitempty"`
	LastError        string `json:"last_error"`
	CreatedAt        int64  `json:"created_at"`
	UpdatedAt        int64  `json:"updated_at"`
	Attempts         int    `json:"attempts"`
	NextRetryAt      int64  `json:"next_retry_at"`
	LastRetryError   string `json:"last_retry_error,omitempty"`
	DeadLettered     bool   `json:"dead_lettered"`
	DeadLetterReason string `json:"dead_letter_reason,omitempty"`
}

func (r *spooledNodeResult) lockKey() string {
	return spoolRecordKey(r.WorkerID, r.NodeExecutionID, r.ExecutionToken, r.WorkerRunID)
}

func (r *spooledNodeResult) finishRequest() execution.NodeFinishRequest {
	return execution.NodeFinishRequest{
		NodeExecutionID: r.NodeExecutionID,
		RootExecutionID: r.RootExecutionID,
		WorkerID:        r.WorkerID,
		WorkerRunID:     r.WorkerRunID,
		ExecutionToken:  r.ExecutionToken,
		Status:          execution.NodeStatus(r.Status),
		ResultCode:      r.ResultCode,
		ResultSummary:   r.ResultSummary,
		OutputRef:       r.OutputRef,
		LastError:       r.LastError,
	}
}

func validateSpooledResult(r *spooledNodeResult) error {
	if r == nil {
		return errors.New("nil spooled result")
	}
	if strings.TrimSpace(r.NodeExecutionID) == "" ||
		strings.TrimSpace(r.RootExecutionID) == "" ||
		strings.TrimSpace(r.WorkerID) == "" ||
		strings.TrimSpace(r.WorkerRunID) == "" ||
		r.ExecutionToken == 0 {
		return errors.New("spooled result missing execution identity")
	}
	switch execution.NodeStatus(r.Status) {
	case execution.NodeSucceeded, execution.NodeFailed, execution.NodeCanceled:
	default:
		return fmt.Errorf("spooled result has non-terminal status %q", r.Status)
	}
	return nil
}

func spoolRecordKey(workerID, nodeExecutionID string, token uint64, workerRunID string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d\x00%s", workerID, nodeExecutionID, token, workerRunID)))
	return hex.EncodeToString(sum[:])
}

func resultSpoolDir(configured string) string {
	if strings.TrimSpace(configured) != "" {
		return configured
	}
	return filepath.Join(os.TempDir(), defaultResultSpoolDirectory)
}

func isUnderTempDir(dir string) bool {
	if strings.TrimSpace(dir) == "" {
		return true
	}
	tmp, err := filepath.Abs(os.TempDir())
	if err != nil {
		return false
	}
	d, err := filepath.Abs(dir)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(tmp, d)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)))
}

type spoolKeyLock struct {
	mu   sync.Mutex
	refs int
}

// resultSpool 是本地磁盘结果暂存与重试调度器。所有文件操作都以
// (worker_id, node_execution_id, execution_token, worker_run_id) 为键隔离。
type spoolOps struct {
	createTemp func(dir, pattern string) (*os.File, error)
	writeFile  func(f *os.File, data []byte) (int, error)
	syncFile   func(f *os.File) error
	rename     func(oldpath, newpath string) error
	remove     func(path string) error
	openDir    func(path string) (*os.File, error)
	syncDir    func(f *os.File) error
}

func defaultSpoolOps() spoolOps {
	return spoolOps{
		createTemp: os.CreateTemp,
		writeFile:  func(f *os.File, data []byte) (int, error) { return f.Write(data) },
		syncFile:   func(f *os.File) error { return f.Sync() },
		rename:     os.Rename,
		remove:     os.Remove,
		openDir:    os.Open,
		syncDir: func(f *os.File) error {
			err := f.Sync()
			// Windows 对目录句柄 fsync 通常不受支持；生产关键持久化语义在
			// 文件 fsync + rename 已保证，目录 fsync 失败在 Windows 忽略。
			if runtime.GOOS == "windows" && err != nil {
				return nil
			}
			return err
		},
	}
}

type resultSpool struct {
	dir   string
	mu    sync.Mutex
	locks map[string]*spoolKeyLock
	ops   spoolOps
}

func newResultSpool(dir string) *resultSpool {
	return &resultSpool{
		dir:   dir,
		locks: make(map[string]*spoolKeyLock),
		ops:   defaultSpoolOps(),
	}
}

func (s *resultSpool) lock(key string) func() {
	s.mu.Lock()
	l := s.locks[key]
	if l == nil {
		l = &spoolKeyLock{}
		s.locks[key] = l
	}
	l.refs++
	s.mu.Unlock()

	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		s.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(s.locks, key)
		}
		s.mu.Unlock()
	}
}

func (s *resultSpool) pathFor(rec *spooledNodeResult) string {
	return filepath.Join(s.dir, rec.lockKey()+resultSpoolFileExt)
}

// Save 原子持久化暂存记录（写临时文件 + fsync + rename）。
func (s *resultSpool) Save(rec *spooledNodeResult) error {
	if err := validateSpooledResult(rec); err != nil {
		return err
	}
	if s == nil || strings.TrimSpace(s.dir) == "" {
		return errors.New("result spool directory is empty")
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return fmt.Errorf("create result spool dir: %w", err)
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal spooled result: %w", err)
	}
	path := s.pathFor(rec)
	ops := s.ops
	if ops.createTemp == nil {
		ops = defaultSpoolOps()
	}
	tmp, err := ops.createTemp(s.dir, ".result-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp spool file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = ops.remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return fmt.Errorf("chmod temp spool file: %w", err)
	}
	if _, err := ops.writeFile(tmp, data); err != nil {
		cleanup()
		return fmt.Errorf("write temp spool file: %w", err)
	}
	if err := ops.syncFile(tmp); err != nil {
		cleanup()
		return fmt.Errorf("sync temp spool file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = ops.remove(tmpName)
		return fmt.Errorf("close temp spool file: %w", err)
	}
	if err := ops.rename(tmpName, path); err != nil {
		_ = ops.remove(tmpName)
		return fmt.Errorf("rename spool file: %w", err)
	}
	dirFile, err := ops.openDir(s.dir)
	if err != nil {
		return fmt.Errorf("open spool dir for fsync: %w", err)
	}
	syncErr := ops.syncDir(dirFile)
	closeErr := dirFile.Close()
	if syncErr != nil {
		return fmt.Errorf("sync spool dir: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close spool dir: %w", closeErr)
	}
	return nil
}

func (s *resultSpool) Delete(rec *spooledNodeResult) error {
	if s == nil {
		return nil
	}
	ops := s.ops
	if ops.remove == nil {
		ops = defaultSpoolOps()
	}
	if err := ops.remove(s.pathFor(rec)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *resultSpool) loadRecord(rec *spooledNodeResult) (*spooledNodeResult, error) {
	data, err := os.ReadFile(s.pathFor(rec))
	if err != nil {
		return nil, err
	}
	var current spooledNodeResult
	if err := json.Unmarshal(data, &current); err != nil {
		return nil, fmt.Errorf("decode spooled result: %w", err)
	}
	if err := validateSpooledResult(&current); err != nil {
		return nil, err
	}
	return &current, nil
}

func (s *resultSpool) loadAll() ([]*spooledNodeResult, []error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, []error{fmt.Errorf("read result spool dir: %w", err)}
	}
	var records []*spooledNodeResult
	var diagnostics []error
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), resultSpoolFileExt) {
			continue
		}
		path := filepath.Join(s.dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			diagnostics = append(diagnostics, fmt.Errorf("read spool file %s: %w", entry.Name(), err))
			continue
		}
		var rec spooledNodeResult
		if err := json.Unmarshal(data, &rec); err != nil {
			diagnostics = append(diagnostics, fmt.Errorf("decode spool file %s: %w", entry.Name(), err))
			continue
		}
		if err := validateSpooledResult(&rec); err != nil {
			diagnostics = append(diagnostics, fmt.Errorf("invalid spool file %s: %w", entry.Name(), err))
			continue
		}
		if rec.lockKey()+resultSpoolFileExt != entry.Name() {
			diagnostics = append(diagnostics, fmt.Errorf("spool file %s identity filename mismatch", entry.Name()))
			continue
		}
		records = append(records, &rec)
	}
	return records, diagnostics
}

func resultSpoolBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return resultSpoolBackoffBase
	}
	d := resultSpoolBackoffBase
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= resultSpoolBackoffMax {
			return resultSpoolBackoffMax
		}
	}
	if d > resultSpoolBackoffMax {
		d = resultSpoolBackoffMax
	}
	return d
}

// recordFinishFailure 更新暂存记录的重试状态：可重试错误按指数退避保留，
// 身份/终态冲突或重试耗尽则标记 DeadLettered（保留文件用于诊断，fail-closed）。
func (s *resultSpool) recordFinishFailure(rec *spooledNodeResult, finished bool, finishErr error, now int64) {
	rec.Attempts++
	rec.UpdatedAt = now
	switch {
	case finishErr == nil && !finished:
		rec.DeadLettered = true
		rec.DeadLetterReason = "finish_rejected_identity_or_terminal_conflict"
		rec.LastRetryError = "FinishNode rejected by ledger (identity mismatch or terminal conflict)"
		rec.NextRetryAt = 0
	case finishErr != nil:
		rec.LastRetryError = finishErr.Error()
		if rec.Attempts >= resultSpoolMaxAttempts {
			rec.DeadLettered = true
			rec.DeadLetterReason = fmt.Sprintf("retry_exhausted_after_%d_attempts", rec.Attempts)
			rec.NextRetryAt = 0
		} else {
			rec.NextRetryAt = now + resultSpoolBackoff(rec.Attempts).Milliseconds()
		}
	default:
		rec.LastRetryError = "FinishNode returned finished=false without error"
	}
	if err := s.Save(rec); err != nil {
		log.Error("persist worker result spool retry state failed",
			zap.String("node_execution_id", rec.NodeExecutionID),
			zap.Error(err))
	}
}

// replayWorkerResultSpool 扫描本地暂存目录并尝试将本 Worker 的结果写回
// MySQL 共享台账。force=true 时忽略退避时间（启动/显式恢复）；后台循环
// 按 NextRetryAt 退避。身份/终态冲突或无法解析的记录 fail-closed 保留诊断。
func replayWorkerResultSpool(ctx context.Context, rt *workerRuntime, force bool) {
	if rt == nil {
		return
	}
	workerID, _, _, _, store, _ := rt.snapshot()
	spool := rt.getResultSpool()
	if spool == nil || store == nil || workerID == "" {
		return
	}
	records, diagnostics := spool.loadAll()
	for _, derr := range diagnostics {
		log.Error("worker result spool record unreadable or invalid; keeping for diagnosis", zap.Error(derr))
	}
	publishWorkerResultSpoolStats(spool, workerID)
	now := time.Now().UnixMilli()
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for _, rec := range records {
		if rec.WorkerID != workerID {
			// 同一主机共享目录时只处理本 Worker 身份的记录。
			continue
		}
		if rec.DeadLettered {
			if force {
				log.Error("worker result spool record is dead-lettered; not writing back",
					zap.String("root_execution_id", rec.RootExecutionID),
					zap.String("node_execution_id", rec.NodeExecutionID),
					zap.String("worker_run_id", rec.WorkerRunID),
					zap.Uint64("execution_token", rec.ExecutionToken),
					zap.String("reason", rec.DeadLetterReason),
					zap.String("last_error", rec.LastRetryError))
			}
			continue
		}
		if !force && rec.NextRetryAt > now {
			continue
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			publishWorkerResultSpoolStats(spool, workerID)
			return
		}
		wg.Add(1)
		go func(r *spooledNodeResult) {
			defer wg.Done()
			defer func() { <-sem }()
			spool.processRecord(ctx, store, r, force)
		}(rec)
	}
	wg.Wait()
	publishWorkerResultSpoolStats(spool, workerID)
}

// spoolStatsSnapshot 统计待提交/死信/损坏文件数量与最老待提交记录年龄。
func (s *resultSpool) statsSnapshot(workerID string) (pending, deadLetters, corrupt int, oldestAgeSeconds float64) {
	if s == nil {
		return 0, 0, 0, 0
	}
	records, diagnostics := s.loadAll()
	now := time.Now().UnixMilli()
	for _, rec := range records {
		if workerID != "" && rec.WorkerID != workerID {
			continue
		}
		if rec.DeadLettered {
			deadLetters++
			continue
		}
		pending++
		if rec.CreatedAt > 0 {
			age := float64(now-rec.CreatedAt) / 1000.0
			if age > oldestAgeSeconds {
				oldestAgeSeconds = age
			}
		}
	}
	return pending, deadLetters, len(diagnostics), oldestAgeSeconds
}

// publishWorkerResultSpoolStats 刷新 Spool 积压/死信/最老记录年龄/损坏文件指标。
// 统计失败不影响任务执行。
func publishWorkerResultSpoolStats(spool *resultSpool, workerID string) {
	pending, dead, corrupt, oldest := spool.statsSnapshot(workerID)
	metrics.SpoolPending.Set(float64(pending))
	metrics.SpoolDeadLetters.Set(float64(dead))
	metrics.SpoolOldestAge.Set(oldest)
	metrics.SpoolCorrupt.Set(float64(corrupt))
	if dead > 0 || corrupt > 0 {
		log.Warn("worker result spool has records requiring attention",
			zap.Int("pending", pending),
			zap.Int("dead_letters", dead),
			zap.Int("corrupt_or_invalid_files", corrupt),
			zap.Float64("oldest_age_seconds", oldest))
	}
}

func (s *resultSpool) processRecord(ctx context.Context, store workerExecutionStore, rec *spooledNodeResult, force bool) {
	unlock := s.lock(rec.lockKey())
	defer unlock()

	current, err := s.loadRecord(rec)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		log.Error("worker result spool record became unreadable; keeping for diagnosis",
			zap.String("node_execution_id", rec.NodeExecutionID),
			zap.Error(err))
		return
	}
	if current.DeadLettered {
		return
	}
	now := time.Now().UnixMilli()
	if !force && current.NextRetryAt > now {
		return
	}
	writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	finished, finishErr := store.FinishNode(writeCtx, current.finishRequest())
	cancel()
	if finishErr == nil && finished {
		if err := s.Delete(current); err != nil {
			log.Error("worker result write-back confirmed but deleting spool file failed",
				zap.String("node_execution_id", current.NodeExecutionID), zap.Error(err))
		}
		log.Info("worker result spool write-back confirmed",
			zap.String("root_execution_id", current.RootExecutionID),
			zap.String("node_execution_id", current.NodeExecutionID),
			zap.String("worker_run_id", current.WorkerRunID),
			zap.Uint64("execution_token", current.ExecutionToken),
			zap.String("status", current.Status))
		return
	}
	s.recordFinishFailure(current, finished, finishErr, now)
	if finishErr == nil && !finished {
		log.Error("worker result spool write-back rejected (identity/terminal conflict); dead-lettered fail-closed",
			zap.String("root_execution_id", current.RootExecutionID),
			zap.String("node_execution_id", current.NodeExecutionID),
			zap.String("worker_run_id", current.WorkerRunID),
			zap.Uint64("execution_token", current.ExecutionToken),
			zap.String("reason", current.DeadLetterReason))
	} else {
		log.Error("worker result spool write-back failed; retry scheduled",
			zap.String("root_execution_id", current.RootExecutionID),
			zap.String("node_execution_id", current.NodeExecutionID),
			zap.String("worker_run_id", current.WorkerRunID),
			zap.Uint64("execution_token", current.ExecutionToken),
			zap.Int("attempts", current.Attempts),
			zap.Bool("dead_lettered", current.DeadLettered),
			zap.String("dead_letter_reason", current.DeadLetterReason),
			zap.Error(finishErr))
	}
}

func startWorkerResultRetryLoop(rt *workerRuntime) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	if rt.retryStop != nil || rt.spool == nil || rt.store == nil || !rt.ready {
		rt.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	rt.retryStop = stop
	rt.mu.Unlock()

	go func() {
		ticker := time.NewTicker(resultSpoolRetryInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				replayWorkerResultSpool(ctx, rt, false)
				cancel()
			}
		}
	}()
}
