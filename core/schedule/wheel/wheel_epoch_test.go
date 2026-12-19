package wheel

import "testing"

// TestWheelEpochPropagation 验证 AddWithEpoch 写入的 Epoch 在秒轮/分轮/时轮级联后
// 仍能随 FireEvent 正确返回，旧 Add 默认为 0。
func TestWheelEpochPropagation(t *testing.T) {
	w := newTestWheel(1000)
	w.addWithEpoch("sec", 1005, 7)
	w.addWithEpoch("min", 1090, 8)
	w.addWithEpoch("hour", 8200, 9)
	w.add("legacy", 1003)

	fired := stepAdvance(w, 8200)
	want := map[string]uint64{
		"sec":    7,
		"min":    8,
		"hour":   9,
		"legacy": 0,
	}
	got := map[string]uint64{}
	for _, ev := range fired {
		if _, exists := got[ev.ID]; exists {
			t.Fatalf("task %s fired more than once", ev.ID)
		}
		got[ev.ID] = ev.Epoch
	}
	for id, epoch := range want {
		e, ok := got[id]
		if !ok {
			t.Fatalf("task %s not fired", id)
		}
		if e != epoch {
			t.Fatalf("task %s epoch=%d, want %d", id, e, epoch)
		}
	}
}
