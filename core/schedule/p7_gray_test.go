package schedule

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/utils/define"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func p7GrayToml(legacy, disable bool) string {
	return fmt.Sprintf(`
[schedule]
nodeid = "master-1"
nodes = ["master-1"]
shardcount = 256
nodevirtuals = 100
legacyexecutionpath = %t
disablenewexecution = %t

[schedule.etcd]
enable = false
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
keyprefix = "/crocodile"
`, legacy, disable)
}

// TestP7ExecutionPathDecisionAndIngressPause 验证：
//   - 默认走新路径；开启 Legacy 且任务无新 Root 时才允许旧路径；
//   - 任务一旦存在新 Root，开启 Legacy 也固定回新路径（禁止回退旧路径）；
//   - DisableNewExecution 阻断 StartRun/RunAutoRoot/API 新 Root 创建且不产生台账。
func TestP7ExecutionPathDecisionAndIngressPause(t *testing.T) {
	setupWorkerTestDB(t)
	p5CreateMasterLogTable(t)
	ctx := context.Background()
	p6InsertTaskByID(t, "310")
	p6InsertTaskByID(t, "311")

	loadCoreConfForTest(t, p7GrayToml(false, false))
	dec, err := decideTaskExecutionPath(ctx, "310")
	if err != nil || !dec.useNew || dec.reason != "legacy_off" {
		t.Fatalf("legacy off decision = %+v err=%v, want new/legacy_off", dec, err)
	}

	loadCoreConfForTest(t, p7GrayToml(true, false))
	dec, err = decideTaskExecutionPath(ctx, "310")
	if err != nil || dec.useNew || dec.path != "legacy" || dec.reason != "legacy_on" {
		t.Fatalf("legacy on no history decision = %+v err=%v, want legacy/legacy_on", dec, err)
	}

	// 创建新执行链路 Root 后，任务路径固定为新状态机。
	root := p6CreateAllowRoot(t, "310", time.Now().UnixNano())
	hasRoots, err := execution.TaskHasExecutionRoots(ctx, "310")
	if err != nil || !hasRoots {
		t.Fatalf("TaskHasExecutionRoots(310) = (%v, %v), want true", hasRoots, err)
	}
	dec, err = decideTaskExecutionPath(ctx, "310")
	if err != nil || !dec.useNew || dec.path != "new" || dec.reason != "task_history" {
		t.Fatalf("legacy on with history decision = %+v err=%v, want new/task_history", dec, err)
	}
	if root == nil || root.RootExecutionID == "" {
		t.Fatalf("created root is empty")
	}

	// 灰度暂停：定时/手动事件 StartRun 不进入旧路径也不创建新 Root。
	loadCoreConfForTest(t, p7GrayToml(true, true))
	dec, err = decideTaskExecutionPath(ctx, "311")
	if err != nil || !dec.paused {
		t.Fatalf("paused decision = %+v err=%v, want paused", dec, err)
	}
	before := testutil.ToFloat64(metrics.ExecutionIngressPaused)
	task := &task2{id: "311", name: "p7-paused-task"}
	task.StartRun(define.Manual)
	if testutil.ToFloat64(metrics.ExecutionIngressPaused) != before+1 {
		t.Fatalf("paused metric did not increase on StartRun skip")
	}
	if has, err := execution.TaskHasExecutionRoots(ctx, "311"); err != nil || has {
		t.Fatalf("paused StartRun created root: has=%v err=%v", has, err)
	}

	// 直接调用 RunAutoRoot 也必须被入口暂停拒绝。
	if _, err := (&MasterExecutor{}).RunAutoRoot(ctx, "311", time.Now().UnixNano()); !errors.Is(err, execution.ErrExecutionIngressPaused) {
		t.Fatalf("RunAutoRoot under pause error = %v, want ErrExecutionIngressPaused", err)
	}

	// API 新 Root 创建在暂停期间拒绝，且不写台账。
	req, err := execution.ParseAPIRequestRaw(
		[]byte(`{"task_id":"311","request_id":"p7-paused-api"}`), execution.TriggerManual)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw() error = %v", err)
	}
	if _, created, err := NewMasterExecutor().CreateAPIRequestValidated(ctx, req); !errors.Is(err, execution.ErrExecutionIngressPaused) || created {
		t.Fatalf("paused CreateAPIRequestValidated = created:%v err:%v, want ingest paused", created, err)
	}
	if has, err := execution.TaskHasExecutionRoots(ctx, "311"); err != nil || has {
		t.Fatalf("paused API created root: has=%v err=%v", has, err)
	}

	// Legacy 开关期间也不允许为新任务创建执行路径 Root。
	loadCoreConfForTest(t, p7GrayToml(true, false))
	reqLegacy, err := execution.ParseAPIRequestRaw(
		[]byte(`{"task_id":"311","request_id":"p7-legacy-api"}`), execution.TriggerManual)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw(legacy) error = %v", err)
	}
	if _, created, err := NewMasterExecutor().CreateAPIRequestValidated(ctx, reqLegacy); !errors.Is(err, execution.ErrLegacyExecutionPathActive) || created {
		t.Fatalf("legacy CreateAPIRequestValidated = created:%v err:%v, want legacy path active", created, err)
	}
	if has, err := execution.TaskHasExecutionRoots(ctx, "311"); err != nil || has {
		t.Fatalf("legacy API created new-path root for fresh task: has=%v err=%v", has, err)
	}
}

// TestP7ExistingRootRecoveryUnderGrayStopAndLegacySwitch 验证 DisableNewExecution
// 与 LegacyExecutionPath 同时开启时，Master 恢复扫描仍驱动已存在 Root 到终态，
// 不重复执行、不丢失既有状态机路径。
func TestP7ExistingRootRecoveryUnderGrayStopAndLegacySwitch(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	ctx := context.Background()
	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)
	root := p6CreateAllowRoot(t, "100", time.Now().UnixNano())

	loadCoreConfForTest(t, p7GrayToml(true, true))
	exec := p5MasterExecutor(conn)
	if _, err := exec.RunAutoRoot(ctx, "100", time.Now().UnixNano()+1); !errors.Is(err, execution.ErrExecutionIngressPaused) {
		t.Fatalf("RunAutoRoot while paused error = %v, want ErrExecutionIngressPaused", err)
	}
	recoverCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := exec.RecoverExecutionsOnce(recoverCtx); err != nil {
		t.Fatalf("RecoverExecutionsOnce() error = %v", err)
	}
	final, err := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
	if err != nil {
		t.Fatalf("Get recovered root error = %v", err)
	}
	if final.Status != execution.RootSucceeded {
		t.Fatalf("recovered root status = %s, want succeeded", final.Status)
	}
	if fake.runCount() != root.ExpectedNodeCount {
		t.Fatalf("worker RunTask calls = %d, want exactly %d (no duplicate execution)",
			fake.runCount(), root.ExpectedNodeCount)
	}
}

// TestP7OldMasterNewWorkerRejectedByDefault 验证 P7-3 兼容矩阵中的
// “旧 Master（仅三字段 TaskReq）+ 新 Worker（生产默认禁止 legacy 开关）”：
// 新 Worker 必须明确拒绝，不能隐式落入无幂等/无 fencing 的旧兼容执行路径。
func TestP7OldMasterNewWorkerRejectedByDefault(t *testing.T) {
	withGetTaskRunner(t, outputRunnerFactory(nil, "should-not-run"))
	rt := &workerRuntime{
		workerID:    "worker-1",
		workerRunID: "run-p7-compat",
		leaseTTL:    30 * time.Second,
		allowLegacy: false,
	}
	withWorkerRuntime(t, rt)
	stream := runTaskOnce(t, &pb.TaskReq{TaskId: "310", TaskType: 1, TaskData: []byte(`{}`)})
	final := stream.last()
	if final.GetPhase() != taskPhaseRejected || final.GetMessage() != "invalid_state" {
		t.Fatalf("old master request final = %+v, want rejected invalid_state", final)
	}
}
