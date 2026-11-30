// Package errgroup code by bilibili/kratos
// https://github.com/bilibili/kratos/blob/master/pkg/sync/errgroup/errgroup.go
package errgroup

import (
	"context"
	"fmt"
	"runtime"
	"sync"
)

// A Group is a collection of goroutines working on subtasks that are part of
// the same overall task.
//
// A zero Group is valid and does not cancel on error.

// Group结构体，用于管理多个goroutine的并发执行，每个goroutine执行一个子任务，当任意一个子任务返回非空错误时，会取消所有正在执行的goroutine
type Group struct {
	err     error
	wg      sync.WaitGroup
	errOnce sync.Once

	workerOnce sync.Once
	ch         chan func(ctx context.Context) error
	chs        []func(ctx context.Context) error

	ctx    context.Context
	cancel func()
}

// WithContext create a Group.
// given function from Go will receive this context,
// 作用：就添加了一个ctx，用于在执行函数时传递上下文信息
func WithContext(ctx context.Context) *Group {
	return &Group{ctx: ctx}
}

// WithCancel create a new Group and an associated Context derived from ctx.
//
// given function from Go will receive context derived from this ctx,
// The derived Context is canceled the first time a function passed to Go
// returns a non-nil error or the first time Wait returns, whichever occurs
// first.
// 派生一个可取消的ctx,并有cancel函数，用于取消所有正在执行的goroutine
func WithCancel(ctx context.Context) *Group {
	ctx, cancel := context.WithCancel(ctx)
	return &Group{ctx: ctx, cancel: cancel}
}

// do 执行一个goroutine，当任意一个goroutine返回非空错误时，会取消所有正在执行的goroutine
// 参数：f - 要执行的函数，参数为context.Context，返回值为error
// 返回值：error - 执行过程中遇到的错误
func (g *Group) do(f func(ctx context.Context) error) {
	ctx := g.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	var err error
	// 延迟函数，用于处理goroutine执行过程中可能发生的panic
	defer func() {
		if r := recover(); r != nil {
			buf := make([]byte, 64<<10)
			buf = buf[:runtime.Stack(buf, false)]
			err = fmt.Errorf("errgroup: panic recovered: %s\n%s", r, buf)
		}
		if err != nil {
			g.errOnce.Do(func() {
				g.err = err
				if g.cancel != nil {
					g.cancel()
				}
			})
		}
		g.wg.Done()
	}()
	//执行任务
	err = f(ctx)
}

// GOMAXPROCS set max goroutine to work.
// 作用：设置最大并发数，默认值为10
// 限制这个 Group 里"同一时刻最多有 n 个任务在并发执行"，多出来的任务排队等。
func (g *Group) GOMAXPROCS(n int) {
	if n <= 0 {
		// panic("errgroup: GOMAXPROCS must great than 0")
		return
	}

	g.workerOnce.Do(func() {
		g.ch = make(chan func(context.Context) error, n)
		// 启动 n 个goroutinue，每个g会监听g.ch这个chan
		// n就是每次可以接收多少个func，就实现了并发的控制
		for i := 0; i < n; i++ {
			go func() {
				for f := range g.ch {
					g.do(f)
				}
			}()
		}
	})
}

// Go calls the given function in a new goroutine.
//
// The first call to return a non-nil error cancels the group; its error will be
// returned by Wait.
// 参数：f - 要执行的函数，参数为context.Context，返回值为error
// Go 把用户的任务 f 交给 Group，根据"有没有设并发上限"决定立刻开协程跑，还是先塞进队列排队。
func (g *Group) Go(f func(ctx context.Context) error) {
	g.wg.Add(1)
	if g.ch != nil {
		select {
		case g.ch <- f:
		default:
			g.chs = append(g.chs, f)
		}
		return
	}
	go g.do(f)
}

// Wait blocks until all function calls from the Go method have returned, then
// returns the first non-nil error (if any) from them.
// 作用：阻塞直到所有从Go方法返回的函数调用完成，然后返回第一个非空错误（如果有）
// 返回值：error - 执行过程中遇到的错误
func (g *Group) Wait() error {
	if g.ch != nil {
		for _, f := range g.chs {
			g.ch <- f
		}
	}
	g.wg.Wait()
	if g.ch != nil {
		close(g.ch) // let all receiver exit
	}
	if g.cancel != nil {
		g.cancel()
	}
	return g.err
}
