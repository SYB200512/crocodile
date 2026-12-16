package schedule

// 本文件是第二阶段（分层时间轮）的资源基线测试，用于与旧版 baseline_test.go 对比。
//
// 重点验证：在 1k/10k/100k 任务下，常驻 goroutine 数不随任务数线性增长
// （时间轮不启动时几乎不新增 goroutine），内存增长远低于"每任务一个 goroutine"。

import (
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/core/schedule/wheel"
)

// TestNewWheelBaseline 测量新架构时间轮在 1k/10k/100k 任务下的资源增长。
//
// 运行方式：
//
//	go test ./core/schedule -run TestNewWheelBaseline -v
func TestNewWheelBaseline(t *testing.T) {
	scales := []int{1_000, 10_000, 100_000}

	for _, n := range scales {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		beforeG := runtime.NumGoroutine()

		w := wheel.New(1024)
		base := time.Now()
		start := time.Now()
		for i := 0; i < n; i++ {
			id := "task-" + strconv.Itoa(i)
			// 将到期时间分布在 0~48h，覆盖秒轮/分轮/时轮/溢出堆
			w.Add(id, base.Add(time.Second*time.Duration(i%172800)))
		}
		elapsed := time.Since(start)

		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		afterG := runtime.NumGoroutine()

		t.Logf("任务数=%d | 常驻goroutine=%d(+%d) | 堆分配=%d字节(%.2fMB) | 堆对象=%d(+%d) | 全部Add耗时=%v",
			n,
			afterG, afterG-beforeG,
			int64(after.HeapAlloc)-int64(before.HeapAlloc),
			float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/1024/1024,
			after.HeapObjects, int64(after.HeapObjects)-int64(before.HeapObjects),
			elapsed,
		)
		runtime.KeepAlive(w) // 保持 w 存活，避免在测量前被 GC 回收
	}
}

// BenchmarkWheelAdd 测量单任务 Add 耗时（含删除同 ID，验证 O(1) 行为）。
func BenchmarkWheelAdd(b *testing.B) {
	w := wheel.New(1024)
	base := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Add("bench", base.Add(time.Second*time.Duration(i)))
	}
}

// BenchmarkWheelRemove 测量单任务 Remove 耗时（验证 O(1) 行为）。
func BenchmarkWheelRemove(b *testing.B) {
	w := wheel.New(1024)
	base := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Add("bench", base.Add(time.Second*time.Duration(i)))
		w.Remove("bench")
	}
}
