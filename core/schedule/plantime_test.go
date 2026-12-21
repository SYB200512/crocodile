package schedule

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/schedule/pool"
	"github.com/labulaka521/crocodile/core/schedule/wheel"
)

// TestFirePlanTimeMsMatchesFireEventSecond 验证计划时间换算：FireEvent.FireTime 是
// 计划执行的整秒时间，plan_time_ms 必须严格等于 FireTime*1000，保证自动触发
// 的幂等键与真实 cron 时刻一一对应。
func TestFirePlanTimeMsMatchesFireEventSecond(t *testing.T) {
	for _, sec := range []int64{0, 1, 1700000000, 1735689600} {
		ev := wheel.FireEvent{ID: "plan", FireTime: sec}
		if got := firePlanTimeMs(ev); got != sec*1000 {
			t.Fatalf("firePlanTimeMs(FireTime=%d) = %d, want %d", sec, got, sec*1000)
		}
	}
}

// TestHandleFirePassesPerEventPlanTime 验证同一任务连续两次到期事件各自携带自己的
// 计划时间：不再经过 task2 共享字段，因此不会出现后一次事件覆盖前一次计划时间、
// 或退化为 startMs 的情况。两次执行创建的 auto Root 的 plan_time_ms 与派发给
// Worker 的 TaskReq.PlanTimeMs 必须分别等于对应 FireEvent 的计划时间。
func TestHandleFirePassesPerEventPlanTime(t *testing.T) {
	setupWorkerTestDB(t)
	activateWorkerTestFence(t, 7)
	p5CreateMasterLogTable(t)
	loadCoreConfForTest(t, p7GrayToml(false, false))

	fake := &fakeMasterWorker{}
	conn := startFakeMasterWorker(t, fake)

	s := &cacheSchedule2{
		ts:          make(map[string]*task2),
		pool:        pool.New(1, 1), // 单 worker + 队列 1：两次事件必然依次排队执行
		newExecutor: func() *MasterExecutor { return p5MasterExecutor(conn) },
	}
	// 与生产 Init2 一致：调度缓存挂到全局 Cron2，执行工厂才会生效。
	Cron2 = s
	t.Cleanup(func() { Cron2 = nil })
	task := &task2{id: "100", name: "p1-plan-time", canrun: true}
	s.ts["100"] = task
	s.pool.Start()

	base := time.Now().Truncate(time.Second).Unix()
	planTimes := []int64{base - 120, base - 60}
	for _, fire := range planTimes {
		s.handleFire(wheel.FireEvent{ID: "100", FireTime: fire})
	}
	// Stop 会排空已接收任务并等待执行完成。
	s.pool.Stop()

	ctx := context.Background()
	conn2, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn2.Close()
	rows, err := conn2.QueryContext(ctx,
		"SELECT plan_time_ms, status, last_error FROM crocodile_task_execution "+
			"WHERE task_id = '100' AND trigger_type = 'auto' ORDER BY plan_time_ms ASC")
	if err != nil {
		t.Fatalf("query auto roots error = %v", err)
	}
	defer rows.Close()

	var gotPlan []int64
	for rows.Next() {
		var planMs int64
		var status string
		var lastErr sql.NullString
		if err := rows.Scan(&planMs, &status, &lastErr); err != nil {
			t.Fatalf("scan auto root error = %v", err)
		}
		if status != string(execution.RootSucceeded) {
			t.Fatalf("auto root plan_time_ms=%d status=%s last_error=%s, want %s",
				planMs, status, lastErr.String, execution.RootSucceeded)
		}
		gotPlan = append(gotPlan, planMs)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate auto roots error = %v", err)
	}
	wantPlan := []int64{planTimes[0] * 1000, planTimes[1] * 1000}
	if len(gotPlan) != len(wantPlan) {
		t.Fatalf("auto roots plan_time_ms = %v, want %v", gotPlan, wantPlan)
	}
	for i := range wantPlan {
		if gotPlan[i] != wantPlan[i] {
			t.Fatalf("auto roots plan_time_ms = %v, want %v", gotPlan, wantPlan)
		}
	}

	// 派发给 Worker 的 TaskReq 也必须携带各自事件的计划时间（每棵树 3 个节点）。
	reqs := fake.runRequests()
	if len(reqs) != 6 {
		t.Fatalf("RunTask calls = %d, want 6", len(reqs))
	}
	counts := map[int64]int{}
	for _, req := range reqs {
		counts[req.GetPlanTimeMs()]++
	}
	for _, want := range wantPlan {
		if counts[want] != 3 {
			t.Fatalf("TaskReq plan_time_ms distribution = %v, want %d x3", counts, want)
		}
	}
}
