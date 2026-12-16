package wheel

import (
	"strconv"
	"testing"
	"time"
)

func newTestWheel(base int64) *Wheel {
	w := New(1024)
	w.curSec = base
	return w
}

func containsID(events []FireEvent, id string) bool {
	for _, ev := range events {
		if ev.ID == id {
			return true
		}
	}
	return false
}

func countID(events []FireEvent, id string) int {
	n := 0
	for _, ev := range events {
		if ev.ID == id {
			n++
		}
	}
	return n
}

// stepAdvance 以不超过 catch-up 上限的步长逐步推进，模拟正常的逐秒 tick，
// 避免单次大步长触发"时钟前跳"分支而绕过级联逻辑。
func stepAdvance(w *Wheel, target int64) []FireEvent {
	var all []FireEvent
	for w.curSec < target {
		next := w.curSec + maxCatchupSteps
		if next > target {
			next = target
		}
		all = append(all, w.advanceLocked(next)...)
	}
	return all
}

// 秒轮内到期触发，且 FireEvent 携带正确的 Gen 与 FireTime。
func TestWheelFireSecond(t *testing.T) {
	w := newTestWheel(1000)
	g := w.add("t1", 1005)

	fired := w.advanceLocked(1005)
	if len(fired) != 1 {
		t.Fatalf("want 1 event, got %d", len(fired))
	}
	ev := fired[0]
	if ev.ID != "t1" || ev.Gen != g || ev.FireTime != 1005 {
		t.Fatalf("unexpected event: %+v (want id=t1 gen=%d fire=1005)", ev, g)
	}
}

// 删除后不再触发。
func TestWheelRemove(t *testing.T) {
	w := newTestWheel(1000)
	w.add("t1", 1005)
	w.Remove("t1")

	if w.Size() != 0 {
		t.Fatalf("size should be 0")
	}
	if fired := w.advanceLocked(1005); containsID(fired, "t1") {
		t.Fatalf("t1 should be removed, got %v", fired)
	}
}

// 删除不存在的任务无副作用。
func TestWheelRemoveNotExist(t *testing.T) {
	w := newTestWheel(1000)
	w.Remove("no-such-id") // 不应 panic
	if w.Size() != 0 {
		t.Fatalf("size should be 0")
	}
}

// Add 返回递增的 Generation。
func TestWheelGenIncrement(t *testing.T) {
	w := newTestWheel(1000)
	if g1 := w.add("t1", 1005); g1 != 1 {
		t.Fatalf("first gen = %d, want 1", g1)
	}
	if g2 := w.add("t1", 1006); g2 != 2 {
		t.Fatalf("second gen = %d, want 2", g2)
	}
	w.Remove("t1")
	if g3 := w.add("t1", 1007); g3 != 3 {
		t.Fatalf("third gen after remove = %d, want 3", g3)
	}
}

// 替换：同一 ID 重新登记，只在新的到期时间触发一次（旧事件失效）。
func TestWheelReplace(t *testing.T) {
	w := newTestWheel(1000)
	w.add("t1", 1005)
	w.add("t1", 1010)

	if fired := w.advanceLocked(1005); containsID(fired, "t1") {
		t.Fatalf("t1 should not fire at old time, got %v", fired)
	}
	fired := w.advanceLocked(1010)
	if countID(fired, "t1") != 1 {
		t.Fatalf("t1 should fire exactly once at new time, got %v", fired)
	}
}

// 分轮降级到秒轮后触发，且不重复触发（跨分钟边界）。
func TestWheelCascadeMinute(t *testing.T) {
	w := newTestWheel(1000)
	w.add("t1", 1090) // 90 秒后 → 分轮（slot 18）

	fired := stepAdvance(w, 1080) // 分轮 slot 18 在 sec=1080 时降级
	if containsID(fired, "t1") {
		t.Fatalf("t1 should not fire during cascade, got %v", fired)
	}
	if w.second[10].Len() == 0 {
		t.Fatalf("t1 should be cascaded into second wheel slot 10")
	}

	fired = stepAdvance(w, 1090)
	if countID(fired, "t1") != 1 {
		t.Fatalf("t1 should fire exactly once, got %v", fired)
	}
}

// 时轮降级到分轮/秒轮后触发（跨小时边界）。
func TestWheelCascadeHour(t *testing.T) {
	w := newTestWheel(1000)
	w.add("t1", 8200) // 7200 秒后 → 时轮

	fired := stepAdvance(w, 8200)
	if countID(fired, "t1") != 1 {
		t.Fatalf("t1 should fire exactly once after hour cascade, got %v", fired)
	}
}

// 溢出堆：超过 24h 进入堆，剩余时间进入时轮范围后降级，最终触发一次。
func TestWheelOverflowHeap(t *testing.T) {
	w := newTestWheel(1000)
	w.add("t1", 1000+86400+10) // 24h + 10s → 溢出堆

	if w.heap.Len() != 1 {
		t.Fatalf("t1 should be in overflow heap, heap len=%d", w.heap.Len())
	}

	fired := stepAdvance(w, 1060) // 每分钟检查堆顶，剩余 <24h 后降级
	if w.heap.Len() != 0 {
		t.Fatalf("t1 should leave overflow heap, heap len=%d", w.heap.Len())
	}
	if containsID(fired, "t1") {
		t.Fatalf("t1 should not fire yet, got %v", fired)
	}
	if w.hour[0].Len() == 0 {
		t.Fatalf("t1 should be cascaded into hour wheel")
	}

	fired = stepAdvance(w, 1000+86400+10)
	if countID(fired, "t1") != 1 {
		t.Fatalf("t1 should fire exactly once from overflow, got %v", fired)
	}
}

// 跨天边界：时轮指针在 24h 处回绕（hour 24 → 0）。
func TestWheelCrossDay(t *testing.T) {
	w := newTestWheel(86340) // 23:59:00
	w.add("t1", 89945)       // 约 1h 后，跨过午夜

	if w.heap.Len() != 0 {
		t.Fatalf("1h 任务不应进堆")
	}
	fired := stepAdvance(w, 89945)
	if countID(fired, "t1") != 1 {
		t.Fatalf("t1 should fire exactly once across day boundary, got %v", fired)
	}
}

// 已到期任务登记时立即触发。
func TestWheelImmediateFire(t *testing.T) {
	w := newTestWheel(1000)
	e := &timerEntry{id: "t1", expireSec: 999, gen: 1}
	fired := w.placeLocked(e)
	if !containsID(fired, "t1") {
		t.Fatalf("overdue task should fire immediately, got %v", fired)
	}
}

// 时钟回拨：不推进、不重复触发。
func TestWheelClockBackward(t *testing.T) {
	w := newTestWheel(1000)
	w.add("t1", 1005)
	if fired := w.advanceLocked(1005); countID(fired, "t1") != 1 {
		t.Fatalf("t1 should fire once, got %v", fired)
	}

	if fired := w.advanceLocked(1003); len(fired) != 0 {
		t.Fatalf("backward advance should fire nothing, got %v", fired)
	}
	if fired := w.advanceLocked(1010); containsID(fired, "t1") {
		t.Fatalf("t1 should not fire twice, got %v", fired)
	}
}

// 时钟前跳超限：触发所有已到期任务，并调用 jump handler，不无限循环。
func TestWheelClockForwardJump(t *testing.T) {
	w := newTestWheel(1000)
	var jumped int64
	w.SetClockJumpHandler(func(steps int64) { jumped = steps })

	w.add("t1", 1005) // 已到期
	w.add("t2", 1040) // 已到期
	w.add("t3", 2000) // 未到期

	fired := w.advanceLocked(1061) // 61 步，超过上限 60
	if jumped != 61 {
		t.Fatalf("jump handler steps = %d, want 61", jumped)
	}
	if !containsID(fired, "t1") || !containsID(fired, "t2") {
		t.Fatalf("t1/t2 should fire, got %v", fired)
	}
	if containsID(fired, "t3") {
		t.Fatalf("t3 should not fire, got %v", fired)
	}
	if w.curSec != 1061 {
		t.Fatalf("curSec should be resynced to 1061, got %d", w.curSec)
	}
}

// catch-up 上限：60 步内逐秒推进，超过 60 步走 jump 分支。
func TestWheelCatchUpLimit(t *testing.T) {
	w := newTestWheel(1000)
	var jumped int64
	w.SetClockJumpHandler(func(steps int64) { jumped = steps })
	w.add("t1", 1005)

	// 恰好 60 步：正常逐秒推进，不触发 jump handler
	fired := w.advanceLocked(1060)
	if jumped != 0 {
		t.Fatalf("jump handler should not be called at 60 steps, got %d", jumped)
	}
	if countID(fired, "t1") != 1 {
		t.Fatalf("t1 should fire once via normal advance, got %v", fired)
	}

	// 继续前跳 61 步：触发 jump 分支
	jumped = 0
	w.add("t2", 1065)
	fired = w.advanceLocked(1121) // 61 步
	if jumped != 61 {
		t.Fatalf("jump handler should be called, got %d", jumped)
	}
	if !containsID(fired, "t2") {
		t.Fatalf("t2 should fire via jump, got %v", fired)
	}
}

// 注入时钟：SetClock 更新当前秒。
func TestWheelSetClock(t *testing.T) {
	w := New(10)
	base := time.Unix(5000, 0)
	w.SetClock(func() time.Time { return base })
	if w.curSec != 5000 {
		t.Fatalf("curSec = %d, want 5000", w.curSec)
	}
}

// 大量任务同一秒到期，全部恰好触发一次。
func TestWheelManyTasksSameTime(t *testing.T) {
	w := newTestWheel(1000)
	const n = 10000
	for i := 0; i < n; i++ {
		w.add(strconv.Itoa(i), 1003)
	}
	fired := w.advanceLocked(1003)
	if len(fired) != n {
		t.Fatalf("want %d fired, got %d", n, len(fired))
	}
	seen := make(map[string]int, n)
	for _, ev := range fired {
		seen[ev.ID]++
		if seen[ev.ID] > 1 {
			t.Fatalf("duplicate fire for %s", ev.ID)
		}
	}
}

// Start/Stop 不泄漏、可重复。
func TestWheelStartStop(t *testing.T) {
	w := New(10)
	w.Start()
	w.Stop()
	w.Start()
	w.Stop()
}

// Fire 通道返回非 nil。
func TestWheelFireChannel(t *testing.T) {
	w := New(10)
	if w.Fire() == nil {
		t.Fatalf("fire channel should not be nil")
	}
}
