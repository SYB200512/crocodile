// Package pool 实现固定大小的内部执行池，用于消费时间轮的到期事件，
// 避免任务集中到期时无限创建 goroutine。
//
// 背压策略：Submit 为阻塞提交，队列满时等待队列空间（可被 Stop 中断），不丢弃任务；
// TrySubmit 为非阻塞提交，队列满时返回 false（显式降级）。
package pool

import (
	"sync"
	"sync/atomic"
)

// Pool 固定大小执行池。
type Pool struct {
	workers int
	queue   chan func()

	stopped  int32 // 0=running, 1=stopped
	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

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
		workers: workers,
		queue:   make(chan func(), queueSize),
		stopCh:  make(chan struct{}),
	}
}

// SetPanicHandler 设置 panic 处理器（可选），用于记录任务执行异常。
func (p *Pool) SetPanicHandler(h func(interface{})) {
	p.onPanic = h
}

// Start 启动 worker。
func (p *Pool) Start() {
	for i := 0; i < p.workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
}

// Submit 阻塞提交任务：队列满时等待队列空间，不丢弃任务；等待可被 Stop 中断。
// 池已停止时返回 false。
func (p *Pool) Submit(fn func()) bool {
	if p.isStopped() {
		return false
	}
	select {
	case p.queue <- fn:
		return true
	case <-p.stopCh:
		return false
	}
}

// TrySubmit 非阻塞提交任务：队列满或池已停止时返回 false（显式丢弃并计数）。
func (p *Pool) TrySubmit(fn func()) bool {
	if p.isStopped() {
		return false
	}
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

// Stop 停止执行池：拒绝新任务，排空已接收任务后退出所有 worker。可重复调用（幂等）。
func (p *Pool) Stop() {
	p.stopOnce.Do(func() {
		atomic.StoreInt32(&p.stopped, 1)
		close(p.stopCh)
	})
	p.wg.Wait()
}

func (p *Pool) isStopped() bool {
	return atomic.LoadInt32(&p.stopped) == 1
}

func (p *Pool) worker() {
	defer p.wg.Done()
	for {
		select {
		case <-p.stopCh:
			p.drain()
			return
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
		case fn := <-p.queue:
			if fn != nil {
				p.safeRun(fn)
			}
		default:
			return
		}
	}
}

func (p *Pool) safeRun(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			if p.onPanic != nil {
				p.onPanic(r)
			}
		}
	}()
	fn()
}
