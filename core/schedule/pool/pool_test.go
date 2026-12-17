package pool

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 并发限制：worker 数固定，不会超过上限。
func TestPoolConcurrencyLimit(t *testing.T) {
	const workers = 2
	p := New(workers, 100)
	p.Start()
	defer p.Stop()

	var (
		mu      sync.Mutex
		current int64
		max     int64
	)
	var wg sync.WaitGroup
	const n = 10
	wg.Add(n)
	for i := 0; i < n; i++ {
		if !p.Submit(func() {
			defer wg.Done()
			mu.Lock()
			current++
			if current > max {
				max = current
			}
			mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			mu.Lock()
			current--
			mu.Unlock()
		}) {
			t.Fatalf("submit should succeed")
		}
	}
	wg.Wait()
	if max != workers {
		t.Fatalf("max concurrency = %d, want %d", max, workers)
	}
}

// 阻塞提交：队列满时 Submit 阻塞等待，不丢弃任务。
func TestPoolSubmitBlocksWhenFull(t *testing.T) {
	p := New(1, 1) // 1 worker，队列容量 1
	p.Start()
	defer p.Stop()

	started := make(chan struct{})
	gate := make(chan struct{})
	p.Submit(func() {
		close(started)
		<-gate
	})
	<-started // worker 正在执行第一个任务，队列已空

	p.Submit(func() {}) // 占满队列

	done := make(chan bool, 1)
	go func() {
		done <- p.Submit(func() {}) // 队列满，应阻塞
	}()

	select {
	case <-done:
		t.Fatalf("third submit should block when queue is full")
	case <-time.After(50 * time.Millisecond):
	}

	close(gate) // 释放 worker，队列腾出空间，阻塞的 Submit 应成功
	select {
	case ok := <-done:
		if !ok {
			t.Fatalf("blocked submit should eventually succeed")
		}
	case <-time.After(time.Second):
		t.Fatalf("blocked submit did not unblock")
	}
}

// Stop 能唤醒阻塞的 Submit。
func TestPoolStopWakesBlockedSubmit(t *testing.T) {
	p := New(1, 1)
	p.Start()

	started := make(chan struct{})
	gate := make(chan struct{})
	p.Submit(func() {
		close(started)
		<-gate
	})
	<-started

	p.Submit(func() {}) // 占满队列

	done := make(chan bool, 1)
	go func() {
		done <- p.Submit(func() {}) // 队列满，阻塞
	}()

	time.Sleep(20 * time.Millisecond)
	stopDone := make(chan struct{})
	go func() {
		p.Stop() // 关闭 stopCh，应唤醒阻塞的 Submit
		close(stopDone)
	}()

	select {
	case ok := <-done:
		if ok {
			t.Fatalf("submit should be interrupted by stop and return false")
		}
	case <-time.After(time.Second):
		t.Fatalf("blocked submit was not woken by stop")
	}

	close(gate) // 释放 worker，使 Stop 的 wg.Wait 返回
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatalf("stop did not complete after releasing worker")
	}
}

// 排空：Stop 时已接收的任务会被执行完再退出。
func TestPoolDrainOnStop(t *testing.T) {
	p := New(1, 10)
	p.Start()

	started := make(chan struct{})
	gate := make(chan struct{})
	p.Submit(func() {
		close(started)
		<-gate
	})
	<-started

	var executed int64
	const n = 5
	for i := 0; i < n; i++ {
		p.Submit(func() { atomic.AddInt64(&executed, 1) })
	}

	// 稍后释放 gate，使 worker 完成第一个任务后进入排空
	go func() {
		time.Sleep(30 * time.Millisecond)
		close(gate)
	}()
	p.Stop() // 阻塞直到 worker 排空队列并退出

	if executed != n {
		t.Fatalf("drained %d tasks, want %d", executed, n)
	}
}

// panic 被捕获，worker 继续存活。
func TestPoolPanicRecovered(t *testing.T) {
	p := New(1, 10)
	var panicked atomic.Value
	p.SetPanicHandler(func(r interface{}) { panicked.Store(r) })
	p.Start()
	defer p.Stop()

	p.Submit(func() { panic("boom") })

	done := make(chan struct{})
	p.Submit(func() { close(done) })
	<-done

	if v, _ := panicked.Load().(string); v != "boom" {
		t.Fatalf("panic handler not called, got %v", panicked.Load())
	}
}

// 重复 Stop 幂等。
func TestPoolRepeatedStop(t *testing.T) {
	p := New(2, 10)
	p.Start()
	p.Stop()
	p.Stop()
	p.Stop()
}

// TrySubmit 非阻塞：队列满时立即返回 false 并计数，不阻塞。
func TestPoolTrySubmit(t *testing.T) {
	p := New(1, 1)
	p.Start()
	defer p.Stop()

	started := make(chan struct{})
	gate := make(chan struct{})
	p.Submit(func() {
		close(started)
		<-gate
	})
	<-started

	if !p.TrySubmit(func() {}) { // 占满队列
		t.Fatalf("first try submit should succeed")
	}
	if p.TrySubmit(func() {}) { // 队列满，应丢弃
		t.Fatalf("second try submit should fail")
	}
	if p.Dropped() != 1 {
		t.Fatalf("dropped = %d, want 1", p.Dropped())
	}
	close(gate)
}

// 并发 Submit 与 Stop 不产生死锁、不 panic。
func TestPoolConcurrentSubmitStop(t *testing.T) {
	p := New(4, 100)
	p.Start()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				p.Submit(func() {})
			}
		}()
	}

	time.Sleep(time.Millisecond)
	p.Stop() // 与提交并发进行

	wg.Wait()
}

// Stop 后拒绝新任务，且已接收任务全部执行完毕（无丢失）。
func TestPoolNoLostTaskOnStop(t *testing.T) {
	p := New(2, 100)
	p.Start()

	var executed int64
	const n = 1000
	for i := 0; i < n; i++ {
		if !p.Submit(func() { atomic.AddInt64(&executed, 1) }) {
			t.Fatalf("submit before stop should succeed")
		}
	}
	p.Stop()
	if executed != n {
		t.Fatalf("lost tasks: executed=%d, want %d", executed, n)
	}
	if p.Submit(func() {}) {
		t.Fatalf("submit after stop should return false")
	}
}

// 高并发 Submit 与 Stop：所有返回 true 的提交都必须被执行，不得丢失。
func TestPoolConcurrentSubmitStopStress(t *testing.T) {
	p := New(4, 64)
	p.Start()

	var submitted, executed int64
	var subWG sync.WaitGroup
	const goroutines = 8
	const perG = 1000
	for g := 0; g < goroutines; g++ {
		subWG.Add(1)
		go func() {
			defer subWG.Done()
			for i := 0; i < perG; i++ {
				if p.Submit(func() { atomic.AddInt64(&executed, 1) }) {
					atomic.AddInt64(&submitted, 1)
				}
			}
		}()
	}

	// 让提交与 Stop 并发进行，制造竞态窗口
	time.Sleep(time.Millisecond)
	p.Stop()
	subWG.Wait()

	if submitted != executed {
		t.Fatalf("lost tasks: submitted=%d executed=%d", submitted, executed)
	}
}
