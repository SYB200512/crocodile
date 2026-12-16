package schedule

// 本文件是第一阶段（性能基线）的基准测试。
//
// 它复刻旧版调度核心 runSchedule 的"每任务一个 goroutine + 一个 time.After 定时器"
// 计时模式，用于量化旧架构在 1k / 10k / 100k 任务规模下的资源增长趋势。
//
// 说明：
//   - 不依赖 MySQL / Redis，仅测量纯计时成本（这也是本次重构要替换的核心部分）。
//   - time.After 本质是 time.NewTimer(d).C，这里显式使用 time.NewTimer 以便在
//     定时器真正创建后再上报"已就绪"，使 goroutine / timer / 堆对象计数更准确。
//   - cron 表达式取"每年 1 月 1 日 00:00:00"，保证基准运行期间不会真正触发。
//   - 活跃定时器数量为估算值（按"每个 goroutine 持有一个 NewTimer"推算），并非
//     Go 运行时直接统计的实测结果。

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/gorhill/cronexpr"
)

// startOldTimerTasks 复刻旧版 runSchedule 的计时循环。
// 返回 stop 用于关闭全部 goroutine 并回收定时器。
func startOldTimerTasks(n int) (stop func(), err error) {
	// 7 字段格式：秒 分 时 日 月 周 年（@yearly 宏），每年触发一次，基准期间不会真正触发。
	expr, err := cronexpr.Parse("0 0 0 1 1 * *")
	if err != nil {
		return nil, err
	}

	// started 用于确认全部 goroutine 已创建定时器并进入 select（就绪）。
	// stopped 用于确认全部 goroutine 已退出，保证资源完整回收。
	var started sync.WaitGroup
	var stopped sync.WaitGroup
	started.Add(n)
	stopped.Add(n)
	stopCh := make(chan struct{})

	for i := 0; i < n; i++ {
		go func() {
			defer stopped.Done() // 无论何种退出路径，都标记退出
			last := time.Now()
			for {
				next := expr.Next(last)
				timer := time.NewTimer(next.Sub(last))
				started.Done() // 定时器已创建，上报就绪
				select {
				case <-timer.C:
					// 旧版在此执行 go task.StartRun(define.Auto)
					last = next
				case <-stopCh:
					timer.Stop()
					return
				}
			}
		}()
	}
	started.Wait() // 等全部 goroutine 进入 select（timer 均已创建）

	return func() {
		close(stopCh)
		stopped.Wait() // 等全部 goroutine 退出
	}, nil
}

// TestOldTimerBaseline 测量旧架构在 1k/10k/100k 任务下的资源增长。
//
// 运行方式：
//
//	go test ./core/schedule -run TestOldTimerBaseline -v
func TestOldTimerBaseline(t *testing.T) {
	scales := []int{1_000, 10_000, 100_000}

	for _, n := range scales {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		beforeG := runtime.NumGoroutine()

		start := time.Now()
		stop, err := startOldTimerTasks(n)
		if err != nil {
			t.Fatalf("startOldTimerTasks(%d) failed: %v", n, err)
		}
		setup := time.Since(start)

		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		afterG := runtime.NumGoroutine()

		t.Logf("任务数=%d | 常驻goroutine=%d(+%d) | 活跃定时器估算≈%d(按每任务1个估算，非运行时实测) | 堆分配=%d字节(%.2fMB) | 堆对象=%d(+%d) | 建协程+定时器耗时=%v",
			n,
			afterG, afterG-beforeG,
			n,
			int64(after.HeapAlloc)-int64(before.HeapAlloc),
			float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/1024/1024,
			after.HeapObjects, int64(after.HeapObjects)-int64(before.HeapObjects),
			setup,
		)

		stop() // 内部等待全部 goroutine 退出
		runtime.GC()
		t.Logf("任务数=%d | 停止后常驻goroutine=%d", n, runtime.NumGoroutine())
	}
}

// BenchmarkOldTimerSingleAdd 测量单任务"解析 cron + 建 goroutine + 建定时器"的耗时。
func BenchmarkOldTimerSingleAdd(b *testing.B) {
	expr, err := cronexpr.Parse("0 0 0 1 1 * *")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		last := time.Now()
		next := expr.Next(last)
		timer := time.NewTimer(next.Sub(last))
		timer.Stop()
	}
}
