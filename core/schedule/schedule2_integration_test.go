package schedule

import (
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/gorhill/cronexpr"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/schedule/pool"
	"github.com/labulaka521/crocodile/core/schedule/wheel"
	"github.com/labulaka521/crocodile/core/utils/define"
)

const testCron = "0 0 0 1 1 * *" // 每年 1 月 1 日 00:00:00，测试期间不会真正触发

// TestMain 初始化全局日志，避免 addtask 等函数调用日志时 nil 指针崩溃。
func TestMain(m *testing.M) {
	if err := log.InitLog(log.Level("error")); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

// newTestSchedule 构造一个不依赖 Redis/MySQL 的调度核心，用于集成测试。
func newTestSchedule() *cacheSchedule2 {
	s := &cacheSchedule2{
		ts:      make(map[string]*task2),
		tw:      wheel.New(100),
		pool:    pool.New(4, 100),
		stopCh:  make(chan struct{}),
		runFunc: func(t *task2, trigger define.Trigger) {},
	}
	s.pool.Start()
	s.tw.Start()
	s.wg.Add(1)
	go s.consumeFire()
	return s
}

// Cron 下一次触发时间：验证 cronexpr 解析与 Next 返回预期的绝对时间。
func TestScheduleCronNext(t *testing.T) {
	expr, err := cronexpr.Parse(testCron)
	if err != nil {
		t.Fatalf("parse failed: %v", err)
	}
	now := time.Now()
	next := expr.Next(now)
	if !next.After(now) {
		t.Fatalf("next should be after now, got %v", next)
	}
	if next.Month() != time.January || next.Day() != 1 ||
		next.Hour() != 0 || next.Minute() != 0 || next.Second() != 0 {
		t.Fatalf("unexpected next fire time: %v", next)
	}
}

// 任务添加与删除：addtask 加入时间轮与缓存，deletetask 同步移除。
func TestScheduleAddDeleteTask(t *testing.T) {
	s := newTestSchedule()
	defer s.Shutdown()

	s.addtask("t1", "t1", testCron, nil, true)
	if s.tw.Size() != 1 {
		t.Fatalf("wheel size = %d, want 1", s.tw.Size())
	}
	if _, ok := s.gettask("t1"); !ok {
		t.Fatalf("task should exist in ts")
	}

	s.deletetask("t1")
	if s.tw.Size() != 0 {
		t.Fatalf("wheel size = %d, want 0", s.tw.Size())
	}
	if _, ok := s.gettask("t1"); ok {
		t.Fatalf("task should be removed from ts")
	}
}

// Generation 校验：同 ID 替换后，旧版本触发事件失效，新版本事件正常执行。
func TestScheduleGenInvalidation(t *testing.T) {
	executed := make(chan string, 10)
	s := newTestSchedule()
	s.runFunc = func(t *task2, trigger define.Trigger) { executed <- t.id }
	defer s.Shutdown()

	s.addtask("t1", "t1", testCron, nil, true)
	t1, _ := s.gettask("t1")
	gen1 := t1.gen

	// 同 ID 替换（模拟 ChangeEvent），gen 递增
	s.addtask("t1", "t1", testCron, nil, true)
	t2, _ := s.gettask("t1")
	gen2 := t2.gen
	if gen1 == gen2 {
		t.Fatalf("generation should increment after replace, got %d", gen1)
	}

	// 旧版本事件应被忽略
	s.handleFire(wheel.FireEvent{ID: "t1", Gen: gen1, FireTime: time.Now().Unix()})
	assertNoExec(t, executed)

	// 新版本事件应执行
	s.handleFire(wheel.FireEvent{ID: "t1", Gen: gen2, FireTime: time.Now().Unix()})
	if id := waitExec(t, executed); id != "t1" {
		t.Fatalf("want t1 executed, got %s", id)
	}
}

// Shutdown：停止时间轮 → 排空 Fire Channel 中已产生的事件 → 停止执行池排空已接收任务。
func TestScheduleShutdownDrain(t *testing.T) {
	var (
		mu       sync.Mutex
		executed int
	)
	// 手动构造：不启动 consumeFire，先注入事件并设置 gen，避免消费与注入的竞态。
	s := &cacheSchedule2{
		ts:     make(map[string]*task2),
		tw:     wheel.New(100),
		pool:   pool.New(4, 100),
		stopCh: make(chan struct{}),
		runFunc: func(t *task2, trigger define.Trigger) {
			mu.Lock()
			executed++
			mu.Unlock()
		},
	}
	s.pool.Start()
	s.tw.Start()

	expr, _ := cronexpr.Parse(testCron)
	const n = 50
	for i := 0; i < n; i++ {
		id := "task-" + strconv.Itoa(i)
		t := &task2{id: id, name: id, expr: expr, canrun: true}
		s.Lock()
		s.ts[id] = t
		s.Unlock()
		// 登记一个已到期任务，事件立即进入 fireCh（无消费者，先缓冲）
		g := s.tw.Add(id, time.Now().Add(-time.Second))
		t.Lock()
		t.gen = g
		t.Unlock()
	}

	// 事件已全部缓冲在 fireCh，且 gens 已设置；此时开始消费并 Shutdown。
	s.wg.Add(1)
	go s.consumeFire()
	s.Shutdown()

	mu.Lock()
	got := executed
	mu.Unlock()
	if got != n {
		t.Fatalf("want %d executed, got %d", n, got)
	}

	// 幂等：重复 Shutdown 不应 panic
	s.Shutdown()
}

func waitExec(t *testing.T, ch chan string) string {
	t.Helper()
	select {
	case id := <-ch:
		return id
	case <-time.After(time.Second):
		t.Fatalf("expected execution, timed out")
		return ""
	}
}

func assertNoExec(t *testing.T, ch chan string) {
	t.Helper()
	select {
	case id := <-ch:
		t.Fatalf("unexpected execution: %s", id)
	case <-time.After(100 * time.Millisecond):
	}
}
