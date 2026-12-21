package wheel

import (
	"fmt"
	"testing"
	"time"
)

// waitForSecondOffset 等待到「墙钟整秒 + off」时刻，用于模拟进程在整秒后的不同相位启动。
func waitForSecondOffset(off time.Duration) {
	target := time.Now().Truncate(time.Second).Add(off)
	for !target.After(time.Now()) {
		target = target.Add(time.Second)
	}
	time.Sleep(time.Until(target))
}

// TestWheelStartupPhaseAlignment 校验时间轮启动相位对齐墙钟整秒：
// 无论进程在整秒后 0/250/500/750/950ms 启动，触发延迟都与启动相位无关，
// 且不提前触发、不遗漏任务、不重复触发。
func TestWheelStartupPhaseAlignment(t *testing.T) {
	offsets := []time.Duration{
		0,
		250 * time.Millisecond,
		500 * time.Millisecond,
		750 * time.Millisecond,
		950 * time.Millisecond,
	}
	// 对齐后触发延迟应仅为调度唤醒抖动（毫秒级）；未对齐时延迟约为启动相位偏移。
	const maxLag = 100 * time.Millisecond

	for _, off := range offsets {
		off := off
		t.Run(fmt.Sprintf("offset_%dms", off.Milliseconds()), func(t *testing.T) {
			waitForSecondOffset(off)

			w := New(16)
			w.Start()
			defer w.Stop()

			start := time.Now()
			base := start.Truncate(time.Second)
			targets := make(map[string]time.Time, 3)
			for i := 1; i <= 3; i++ {
				id := fmt.Sprintf("phase-%d", i)
				at := base.Add(time.Duration(i) * time.Second)
				targets[id] = at
				w.Add(id, at)
			}

			seen := make(map[string]int, len(targets))
			timeout := time.After(8 * time.Second)
			for len(seen) < len(targets) {
				select {
				case ev := <-w.Fire():
					planned, ok := targets[ev.ID]
					if !ok {
						t.Fatalf("unexpected fire event %q", ev.ID)
					}
					lag := time.Since(planned)
					if lag < 0 {
						t.Fatalf("task %s fired %.3fms before planned time (must not fire early)", ev.ID, float64(-lag)/float64(time.Millisecond))
					}
					if lag > maxLag {
						t.Fatalf("task %s fired %dms after planned time, want <= %dms (phase offset %dms)",
							ev.ID, lag.Milliseconds(), maxLag.Milliseconds(), off.Milliseconds())
					}
					seen[ev.ID]++
					if seen[ev.ID] > 1 {
						t.Fatalf("task %s fired %d times, want 1", ev.ID, seen[ev.ID])
					}
				case <-timeout:
					t.Fatalf("timeout waiting for due tasks: fired=%v want=%d", seen, len(targets))
				}
			}
		})
	}
}

// TestWheelImmediateFireDuringAlignmentWait 校验对齐等待期间新增的「已到期」任务
// 立即产出事件，不会被对齐等待吞掉。
func TestWheelImmediateFireDuringAlignmentWait(t *testing.T) {
	w := New(4)
	w.Start()
	defer w.Stop()

	due := time.Now().Add(-2 * time.Second)
	w.Add("already-due", due)

	select {
	case ev := <-w.Fire():
		if ev.ID != "already-due" {
			t.Fatalf("fire event id = %q, want already-due", ev.ID)
		}
		if ev.FireTime != due.Unix() {
			t.Fatalf("FireTime = %d, want %d", ev.FireTime, due.Unix())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("already due task was not emitted during boundary alignment wait")
	}
}

// TestWheelStopDuringAlignmentWait 校验对齐等待期间 Stop 能立即中断：
// 不残留 goroutine，且 Stop 之后不再产生新的触发事件。
func TestWheelStopDuringAlignmentWait(t *testing.T) {
	w := New(4)
	w.Start()

	// 保证 Stop 落在首次整秒边界等待窗口内（刚启动时必然处于等待中）。
	time.Sleep(5 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		w.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop blocked while waiting for the first second boundary")
	}

	select {
	case ev := <-w.Fire():
		t.Fatalf("fire event produced after Stop: %+v", ev)
	case <-time.After(100 * time.Millisecond):
	}
}

// TestWheelTickAfterAlignmentStaysAligned 校验对齐后的持续每秒推进仍然贴合整秒边界。
func TestWheelTickAfterAlignmentStaysAligned(t *testing.T) {
	w := New(16)
	w.Start()
	defer w.Stop()

	base := time.Now().Truncate(time.Second)
	planned := base.Add(4 * time.Second)
	w.Add("steady", planned)

	select {
	case ev := <-w.Fire():
		if ev.ID != "steady" {
			t.Fatalf("fire event id = %q", ev.ID)
		}
		lag := time.Since(planned)
		if lag < 0 || lag > 100*time.Millisecond {
			t.Fatalf("steady tick lag = %dms, want 0..100ms", lag.Milliseconds())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("steady tick task did not fire")
	}
}
