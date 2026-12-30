package schedule

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	commonlog "github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type p6SpoolFakeStore struct {
	mu          sync.Mutex
	finishCalls map[string]int
	finishFunc  func(req execution.NodeFinishRequest) (bool, error)
}

func (f *p6SpoolFakeStore) AcceptNode(context.Context, execution.NodeAcceptRequest) (execution.AcceptDecision, error) {
	return execution.AcceptDecision{}, nil
}
func (f *p6SpoolFakeStore) ResolveAcceptCommit(context.Context, execution.NodeAcceptRequest) (execution.AcceptDecision, error) {
	return execution.AcceptDecision{}, nil
}
func (f *p6SpoolFakeStore) Get(context.Context, string) (*execution.NodeExecution, error) {
	return nil, execution.ErrNotFound
}
func (f *p6SpoolFakeStore) FinishNode(_ context.Context, req execution.NodeFinishRequest) (bool, error) {
	f.mu.Lock()
	if f.finishCalls == nil {
		f.finishCalls = map[string]int{}
	}
	f.finishCalls[req.NodeExecutionID]++
	fn := f.finishFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return true, nil
}
func (f *p6SpoolFakeStore) RenewNodeLease(context.Context, string, string, string, uint64, int64) (bool, error) {
	return true, nil
}
func (f *p6SpoolFakeStore) CancelNodeExecution(context.Context, execution.NodeCancelRequest) (execution.NodeCancelResult, error) {
	return execution.NodeCancelResult{}, nil
}
func (f *p6SpoolFakeStore) MarkWorkerInterrupted(context.Context, string, string) (int64, error) {
	return 0, nil
}

func p6SpoolRecord(seq int) *spooledNodeResult {
	return &spooledNodeResult{
		NodeExecutionID: "node-" + string(rune('a'+seq)),
		RootExecutionID: "root-p6",
		WorkerID:        "w1",
		WorkerRunID:     "run-p6",
		ExecutionToken:  7,
		Status:          string(execution.NodeSucceeded),
		ResultSummary:   "ok",
		CreatedAt:       time.Now().UnixMilli(),
		UpdatedAt:       time.Now().UnixMilli(),
	}
}

func TestP6ResultSpoolFilesystemFailuresAndCorruptionHandling(t *testing.T) {
	commonlog.InitLog(commonlog.Level("error"))
	rec := p6SpoolRecord(0)

	cases := []struct {
		name   string
		mutate func(ops *spoolOps)
	}{
		{"create_temp_fail", func(ops *spoolOps) {
			ops.createTemp = func(string, string) (*os.File, error) { return nil, errors.New("temp fail") }
		}},
		{"write_fail", func(ops *spoolOps) {
			ops.writeFile = func(*os.File, []byte) (int, error) { return 0, errors.New("write fail") }
		}},
		{"fsync_fail", func(ops *spoolOps) {
			ops.syncFile = func(*os.File) error { return errors.New("fsync fail") }
		}},
		{"rename_fail", func(ops *spoolOps) {
			ops.rename = func(string, string) error { return errors.New("rename fail") }
		}},
		{"dir_open_fail", func(ops *spoolOps) {
			ops.openDir = func(string) (*os.File, error) { return nil, errors.New("open dir fail") }
		}},
		{"dir_fsync_fail", func(ops *spoolOps) {
			ops.syncDir = func(*os.File) error { return errors.New("dir fsync fail") }
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			spool := newResultSpool(dir)
			tc.mutate(&spool.ops)
			if err := spool.Save(rec); err == nil {
				t.Fatalf("Save succeeded, want error")
			}
			// 临时文件必须清理；rename 之前失败不得出现目标文件。
			entries, _ := os.ReadDir(dir)
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".tmp") {
					t.Fatalf("temp file leaked: %s", e.Name())
				}
				if tc.name != "dir_open_fail" && tc.name != "dir_fsync_fail" &&
					strings.HasSuffix(e.Name(), resultSpoolFileExt) {
					t.Fatalf("unexpected final file after failed save: %s", e.Name())
				}
			}
		})
	}

	// 损坏文件与身份不匹配文件必须保留并计入损坏指标，不能被静默删除。
	dir := t.TempDir()
	spool := newResultSpool(dir)
	if err := os.WriteFile(filepath.Join(dir, "corrupt.json"), []byte("{bad json"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	valid := p6SpoolRecord(1)
	data, _ := json.Marshal(valid)
	if err := os.WriteFile(filepath.Join(dir, "wrong-identity.json"), data, 0o600); err != nil {
		t.Fatalf("write mismatch file: %v", err)
	}
	if err := spool.Save(p6SpoolRecord(2)); err != nil {
		t.Fatalf("Save pending record error = %v", err)
	}
	publishWorkerResultSpoolStats(spool, "w1")
	if got := testutil.ToFloat64(metrics.SpoolPending); got != 1 {
		t.Fatalf("SpoolPending = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.SpoolCorrupt); got != 2 {
		t.Fatalf("SpoolCorrupt = %v, want 2", got)
	}
	records, diags := spool.loadAll()
	if len(records) != 1 || len(diags) != 2 {
		t.Fatalf("loadAll = (%d records, %d diags), want (1, 2)", len(records), len(diags))
	}
	for _, name := range []string{"corrupt.json", "wrong-identity.json"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("diagnostic file %s was deleted: %v", name, err)
		}
	}
}

func TestP6ResultSpoolDeadLetterReplayOnlyFinishNodeAndConcurrency(t *testing.T) {
	commonlog.InitLog(commonlog.Level("error"))
	dir := t.TempDir()
	spool := newResultSpool(dir)
	// 2 条正常记录 + 1 条身份冲突记录(dead-letter 保留 Root/Node 标识)。
	for i := 0; i < 2; i++ {
		if err := spool.Save(p6SpoolRecord(i)); err != nil {
			t.Fatalf("Save record %d error = %v", i, err)
		}
	}
	dead := p6SpoolRecord(2)
	if err := spool.Save(dead); err != nil {
		t.Fatalf("Save dead record error = %v", err)
	}
	store := &p6SpoolFakeStore{finishFunc: func(req execution.NodeFinishRequest) (bool, error) {
		if req.NodeExecutionID == dead.NodeExecutionID {
			return false, nil // 身份/终态冲突 -> dead letter
		}
		time.Sleep(20 * time.Millisecond)
		return true, nil
	}}
	rt := &workerRuntime{workerID: "w1", workerRunID: "run-p6", store: store, spool: spool, ready: true}

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			replayWorkerResultSpool(context.Background(), rt, true)
		}()
	}
	wg.Wait()

	store.mu.Lock()
	for _, rec := range []*spooledNodeResult{p6SpoolRecord(0), p6SpoolRecord(1)} {
		if n := store.finishCalls[rec.NodeExecutionID]; n != 1 {
			t.Fatalf("FinishNode calls for %s = %d, want 1 (no duplicate replay)", rec.NodeExecutionID, n)
		}
	}
	if n := store.finishCalls[dead.NodeExecutionID]; n == 0 {
		t.Fatalf("dead-letter record was never attempted")
	}
	store.mu.Unlock()

	records, diags := spool.loadAll()
	if len(diags) != 0 {
		t.Fatalf("spool diagnostics = %v", diags)
	}
	if len(records) != 1 {
		t.Fatalf("remaining records = %d, want 1 dead-lettered", len(records))
	}
	got := records[0]
	if !got.DeadLettered || got.RootExecutionID != "root-p6" || got.NodeExecutionID != dead.NodeExecutionID {
		t.Fatalf("dead-letter record lost identity/reason: %+v", got)
	}
	if got.DeadLetterReason == "" {
		t.Fatalf("dead-letter reason is empty")
	}
	pending, deadCount, corrupt, oldest := spool.statsSnapshot("w1")
	if pending != 0 || deadCount != 1 || corrupt != 0 || oldest != 0 {
		t.Fatalf("stats = pending=%d dead=%d corrupt=%d oldest=%v", pending, deadCount, corrupt, oldest)
	}
	if testutil.ToFloat64(metrics.SpoolDeadLetters) != 1 {
		t.Fatalf("SpoolDeadLetters = %v, want 1", testutil.ToFloat64(metrics.SpoolDeadLetters))
	}
}

func TestP6ResultSpoolBackoffExhaustionDeadLetters(t *testing.T) {
	commonlog.InitLog(commonlog.Level("error"))
	oldMax := resultSpoolMaxAttempts
	resultSpoolMaxAttempts = 2
	defer func() { resultSpoolMaxAttempts = oldMax }()

	dir := t.TempDir()
	spool := newResultSpool(dir)
	rec := p6SpoolRecord(5)
	if err := spool.Save(rec); err != nil {
		t.Fatalf("Save error = %v", err)
	}
	now := time.Now().UnixMilli()
	spool.recordFinishFailure(rec, false, errors.New("mysql unavailable"), now)
	loaded, err := spool.loadRecord(rec)
	if err != nil {
		t.Fatalf("loadRecord error = %v", err)
	}
	if loaded.DeadLettered || loaded.Attempts != 1 || loaded.NextRetryAt <= now {
		t.Fatalf("after attempt1 = %+v, want retry scheduled", loaded)
	}
	spool.recordFinishFailure(loaded, false, errors.New("mysql unavailable"), now+1)
	loaded, err = spool.loadRecord(rec)
	if err != nil {
		t.Fatalf("loadRecord error = %v", err)
	}
	if !loaded.DeadLettered || loaded.Attempts != 2 ||
		loaded.DeadLetterReason != "retry_exhausted_after_2_attempts" {
		t.Fatalf("after attempt2 = %+v, want dead-lettered", loaded)
	}
}
