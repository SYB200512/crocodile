// Package pool 实现固定大小的内部执行池，用于消费时间轮的到期事件，
// 避免任务集中到期时无限创建 goroutine。
//
// 背压策略：Submit 为阻塞提交，队列满时等待队列空间（可被 Stop 中断），不丢弃任务；
// TrySubmit 为非阻塞提交，队列满时返回 false（显式降级）。
//
// 生命周期安全（Submit/Stop 并发）：
//   - Submit/TrySubmit 在 mu 下原子地检查 stopping 并登记 inflight，随后释放锁再进行
//     （可能的）阻塞发送，因此不会在持有生命周期锁时阻塞等待队列空间。
//   - Stop 分四步：置 stopping（拒绝新任务）→ 关闭 stopSubmitCh（中断阻塞中的提交）
//     → inflight.Wait()（确保不再有新任务入队）→ 关闭 stopWorkersCh（通知 worker 排空退出）
//     → wg.Wait()（确保所有已接收任务执行完毕）。
//   - 由于 stopWorkersCh 在 inflight.Wait() 之后才关闭，可严格保证：Stop 返回后，
//     不会再有任务成功入队，且已入队的任务全部执行完毕，不会因 select 随机选择而丢失。
package pool

import (
	"sync"
	"sync/atomic"
)

// Pool 固定大小执行池。
type Pool struct {
	workers int
	queue   chan func()

	mu       sync.Mutex
	stopping bool

	stopSubmitCh  chan struct{} // 关闭后中断阻塞中的 Submit/TrySubmit
	stopWorkersCh chan struct{} // 关闭后通知 worker 排空队列并退出
	stopOnce      sync.Once
	drainOnce     sync.Once
	inflight      sync.WaitGroup // 跟踪已通过 stopping 检查、尚未完成发送的提交
	wg            sync.WaitGroup // 跟踪 worker，确保所有 worker 都执行完毕

	dropped int64
	onPanic func(interface{})
}

// New 创建执行池。workers 为 worker 数量，queueSize 为任务队列容量，<=0 时取默认值。
func New(workers, queueSize int) *Pool {
	if workers <= 0 {
		workers = 1
	}
	if queueSize <= 0 {
		queueSize = workers
	}
	return &Pool{
		workers:       workers,
		queue:         make(chan func(), queueSize),
		stopSubmitCh:  make(chan struct{}),
		stopWorkersCh: make(chan struct{}),
	}
}

// SetPanicHandler 设置 panic 处理器（可选），用于记录任务执行异常。
func (p *Pool) SetPanicHandler(h func(interface{})) {
	p.onPanic = h
}

// Start 启动 worker。
func (p *Pool) Start() {
	for i := 0; i < p.workers; i++ {
		//worker启动前，先增加wg的计数，记录worker的数量，确保所有worker都可以执行完毕
		p.wg.Add(1)
		go p.worker()
	}
}

// Submit 阻塞提交任务：队列满时等待队列空间，不丢弃任务；等待可被 Stop 中断。
// 池已停止时返回 false。
func (p *Pool) Submit(fn func()) bool {
	p.mu.Lock()
	if p.stopping {
		p.mu.Unlock()
		return false
	}
	p.inflight.Add(1)
	p.mu.Unlock()

	defer p.inflight.Done()
	select {
	case p.queue <- fn:
		return true
	case <-p.stopSubmitCh:
		return false
	}
}

// TrySubmit 非阻塞提交任务：队列满或池已停止时返回 false（显式丢弃并计数）。
func (p *Pool) TrySubmit(fn func()) bool {
	p.mu.Lock()
	if p.stopping {
		p.mu.Unlock()
		return false
	}
	p.inflight.Add(1)
	p.mu.Unlock()

	defer p.inflight.Done()
	select {
	case p.queue <- fn:
		return true
	default:
		atomic.AddInt64(&p.dropped, 1)
		return false
	}
}

// Dropped 返回因 TrySubmit 队列满被丢弃的任务数。
func (p *Pool) Dropped() int64 {
	return atomic.LoadInt64(&p.dropped)
}

// Stop 停止执行池：拒绝新任务，中断阻塞中的提交，排空已接收任务后退出所有 worker。
// 可重复调用（幂等）。
func (p *Pool) Stop() {
	// 第一步：拒绝新任务并中断阻塞中的提交（仅执行一次）
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopping = true
		p.mu.Unlock()
		close(p.stopSubmitCh)
	})
	// 第二步：等待所有 in-flight 提交结束，确保之后不再有新任务入队
	p.inflight.Wait()
	// 第三步：通知 worker 排空队列并退出（仅执行一次）
	p.drainOnce.Do(func() { close(p.stopWorkersCh) })
	// 第四步：等待所有 worker 退出（此时队列已排空）
	p.wg.Wait()
}

func (p *Pool) worker() {
	//首先减少wg的计数，确保所有worker都可以执行完毕
	defer p.wg.Done()
	for {
		select {
		//如果stopWorkersCh被关闭，说明池已停止，排空队列中的任务并退出
		case <-p.stopWorkersCh:
			p.drain()
			return
		//如果有任务入队，执行任务
		case fn := <-p.queue:
			if fn != nil {
				p.safeRun(fn)
			}
		}
	}
}

// drain 排空队列中已接收但未执行的任务。
func (p *Pool) drain() {
	for {
		select {
		//如果队列中没有任务，说明队列已排空，退出
		//如果还有任务就执行任务，确保所有任务都可以执行完毕
		case fn := <-p.queue:
			if fn != nil {
				p.safeRun(fn)
			}
		default:
			return
		}
	}
}

// safeRun 安全执行任务，捕获 panic 并调用 onPanic 处理器。
func (p *Pool) safeRun(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			if p.onPanic != nil {
				p.onPanic(r)
			}
		}
	}()
	//fn是任务函数，执行任务
	fn()
}
