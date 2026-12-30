// Package wheel 实现分层时间轮，用于替换旧版"每任务一个 goroutine + time.After"的计时方式。
//
// 结构：秒轮(60格×1s) → 分轮(60格×1min) → 时轮(24格×1h) → 溢出最小堆(≥24h)。
// 只有秒轮（最细层）真正触发任务，上层轮只负责向更细粒度轮降级。
//
// 复杂度：Add/Remove 通过 map[id]*timerEntry 维护索引，配合每格链表节点指针，
// 实现接近 O(1) 的添加与删除（详见 Benchmark）。
//
// 时钟语义：
//   - tick 使用 time.Ticker（基于单调时钟）保证稳定推进；
//   - 槽位定位与到期判断使用墙钟（cron 的绝对到期时间是墙钟语义），支持注入时钟以测试。
//   - 时钟回拨：不推进、不重复触发，等时钟追回后继续。
//   - 时钟前跳：单次推进步数超过 maxCatchupSteps 时，不再逐秒补跑，而是直接触发所有
//     已到期任务，并通过 ClockJumpHandler 记录跳变（不静默丢弃）。
package wheel

import (
	"container/heap"
	"container/list"
	"sync"
	"time"
)

const (
	// 各层跨度（秒）
	secondSpan = int64(60)
	minuteSpan = int64(3600)
	hourSpan   = int64(86400)

	// 层级编号
	levelSecond = 0
	levelMinute = 1
	levelHour   = 2
	levelHeap   = 3

	// maxCatchupSteps 单次时钟前跳允许的最大补跑步数。
	maxCatchupSteps = int64(60)
)

// FireEvent 时间轮触发事件。FireTime 表示计划触发时间（墙钟 epoch 秒），
// 而不是实际被消费的时间。
type FireEvent struct {
	ID       string
	Gen      uint64
	FireTime int64
	// Epoch 分片所有权代次（本地），用于使分片迁移后的旧事件失效。
	Epoch uint64
}

// timerEntry 表示一个已登记的时间轮定时任务，并保存其在轮/堆中的位置索引，
// 用于 O(1) 删除。gen 为本次登记的版本号，用于使旧事件失效。
type timerEntry struct {
	id        string
	expireSec int64
	gen       uint64
	epoch     uint64

	placed  bool          // 是否位于某个槽或堆中
	level   int           //任务时间等级
	slot    int           //任务到期时间在时间轮的槽位
	elem    *list.Element //任务在时间轮的链表节点指针
	heapIdx int           //任务在溢出最小堆中的索引，用于快速定位任务
}

// timerHeap 溢出最小堆，按 expireSec 升序。
type timerHeap []*timerEntry

func (h timerHeap) Len() int           { return len(h) }
func (h timerHeap) Less(i, j int) bool { return h[i].expireSec < h[j].expireSec }
func (h timerHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].heapIdx = i; h[j].heapIdx = j }
func (h *timerHeap) Push(x interface{}) {
	e := x.(*timerEntry)
	e.heapIdx = len(*h)
	*h = append(*h, e)
}
func (h *timerHeap) Pop() interface{} {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.heapIdx = -1
	*h = old[:n-1]
	return e
}

// Wheel 分层时间轮。
type Wheel struct {
	mu sync.Mutex

	second [60]*list.List         //秒轮，60格×1s
	minute [60]*list.List         //分轮，60格×1min
	hour   [24]*list.List         //时轮，24格×1h
	heap   timerHeap              //溢出最小堆，用于存储到期时间超过24小时的任务
	index  map[string]*timerEntry //每个任务的索引，用于快速定位任务在轮/堆中的位置
	gen    map[string]uint64      // 每个任务的版本计数器

	curSec int64 //当前时间，用于计算任务的到期时间

	now         func() time.Time  // 可注入时钟
	onClockJump func(steps int64) //时钟前跳超限时的处理器（用于记录跳变），可选）
	// onEmit 触发事件发射观察器（可选，仅用于延迟观测），不得阻塞。
	onEmit func(ev FireEvent, lag time.Duration)

	fireCh   chan FireEvent //触发事件通道，用于发送到期任务的事件
	stopCh   chan struct{}  //停止通道，用于通知时间轮停止
	stopOnce sync.Once      //确保只停止一次
	wg       sync.WaitGroup //等待组，用于等待所有任务执行完毕
	started  bool           //是否已启动时间轮
}

// New 创建时间轮。fireChanSize 为触发通道容量（背压缓冲），<=0 时取默认 1024。
func New(fireChanSize int) *Wheel {
	//如果触发通道容量小于等于0，默认1024
	if fireChanSize <= 0 {
		fireChanSize = 1024
	}
	//初始化时间轮，先初始化秒轮、分轮、时轮、溢出最小堆、索引、版本计数器、当前时间、时钟、触发通道、停止通道、等待组、是否已启动
	w := &Wheel{
		index:  make(map[string]*timerEntry),
		gen:    make(map[string]uint64),
		fireCh: make(chan FireEvent, fireChanSize),
		stopCh: make(chan struct{}),
		curSec: time.Now().Unix(),
		now:    time.Now,
	}
	for i := 0; i < 60; i++ {
		w.second[i] = list.New()
		w.minute[i] = list.New()
	}
	for i := 0; i < 24; i++ {
		w.hour[i] = list.New()
	}
	//init函数初始化溢出最小堆,用于存储到期时间超过24小时的任务，按expireSec升序
	heap.Init(&w.heap)
	return w
}

// SetClock 注入时钟，必须在 Start 前调用（主要用于单元测试）。
func (w *Wheel) SetClock(now func() time.Time) {
	w.mu.Lock()
	w.now = now
	w.curSec = now().Unix()
	w.mu.Unlock()
}

// SetClockJumpHandler 设置时钟前跳超限时的处理器（用于记录跳变），可选。
func (w *Wheel) SetClockJumpHandler(fn func(steps int64)) {
	w.mu.Lock()
	w.onClockJump = fn
	w.mu.Unlock()
}

// SetEmitObserver 设置触发事件发射观察器（可选）。fn 在事件写入触发通道之前同步调用，
// lag 表示「计划触发时刻 → 实际写入触发通道」的延迟，即时间轮自身的触发延迟。
// fn 不得阻塞，也不得回调 Wheel（会与 w.mu 竞争）。
func (w *Wheel) SetEmitObserver(fn func(ev FireEvent, lag time.Duration)) {
	w.mu.Lock()
	w.onEmit = fn
	w.mu.Unlock()
}

// Add 添加或替换一个定时任务，在 expireAt 到达时通过 Fire 通道触发。
// 返回本次登记的版本号（Generation），版本号由 wheel 统一管理、单调递增。
func (w *Wheel) Add(id string, expireAt time.Time) uint64 {
	return w.addWithEpoch(id, expireAt.Unix(), 0)
}

// AddWithEpoch 添加或替换定时任务并记录分片所有权代次，事件触发时通过 FireEvent.Epoch 返回。
func (w *Wheel) AddWithEpoch(id string, expireAt time.Time, epoch uint64) uint64 {
	return w.addWithEpoch(id, expireAt.Unix(), epoch)
}

// Remove 删除一个定时任务。任务不存在时无副作用。
func (w *Wheel) Remove(id string) {
	w.mu.Lock()
	if old, ok := w.index[id]; ok {
		//先删除时间轮中的任务
		w.detachLocked(old)
		//再删除时间轮中已拥有任务索引中的任务id
		delete(w.index, id)
	}
	w.mu.Unlock()
}

// Size 返回当前登记的任务数。
func (w *Wheel) Size() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.index)
}

// Fire 返回触发通道。到期任务以 FireEvent 形式写入该通道。
func (w *Wheel) Fire() <-chan FireEvent {
	return w.fireCh
}

// Start 启动时间轮的 tick goroutine。
func (w *Wheel) Start() {
	w.mu.Lock()
	//如果时间轮已启动，直接返回
	if w.started {
		w.mu.Unlock()
		return
	}
	w.started = true
	//记录当前时间，用于计算任务的到期时间
	nowFn := w.now
	w.mu.Unlock()

	//wg.Add(1)表示增加一个等待任务，用于等待tick goroutine退出
	w.wg.Add(1)
	//启动时间轮的tick goroutine，用于定时检查任务是否到期并触发事件
	go w.run(nowFn)
}

// Stop 停止时间轮并等待 tick goroutine 退出。Stop 后不再产生新的触发事件。
func (w *Wheel) Stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	w.wg.Wait()
}

func (w *Wheel) add(id string, expireSec int64) uint64 {
	return w.addWithEpoch(id, expireSec, 0)
}

// 放任务进入时间轮的实际函数，根据任务的到期时间选择层级并放入
// 若已到期，直接返回待触发的任务事件
// 参数：id为任务的唯一标识，expireSec为任务的到期时间，epoch为任务的分片所有权代次
func (w *Wheel) addWithEpoch(id string, expireSec int64, epoch uint64) uint64 {
	//fired是待触发的任务事件，若已到期，直接返回
	//gen是任务的版本号，用于唯一标识任务，为了防止任务被重复添加
	var fired []FireEvent
	var gen uint64

	//先上锁，确保任务的版本号是递增的，防止任务被重复添加
	w.mu.Lock()

	//这个id的任务版本号+1，
	gen = w.gen[id] + 1
	w.gen[id] = gen
	//如果任务已存在，先删除旧的任务
	if old, ok := w.index[id]; ok {
		w.detachLocked(old)
		delete(w.index, id)
	}
	//创建任务节点，记录任务的id,到期时间、版本号、epoch:分片所有权代次
	e := &timerEntry{id: id, expireSec: expireSec, gen: gen, epoch: epoch}
	w.index[id] = e
	fired = w.placeLocked(e) //根据任务的到期时间选择层级并放入时间轮，或者已到期直接返回fireEvent事件
	w.mu.Unlock()

	//如果placeLocked直接返回了已到期事件，立即写进fireCh通道
	w.emit(fired)
	return gen
}

// placeLocked 根据剩余时间选择层级并放入。若已到期，直接返回待触发事件。
// 调用方需持有 w.mu。
func (w *Wheel) placeLocked(e *timerEntry) []FireEvent {
	//计算任务的到期时间与当前时间的差值，单位为秒
	delay := e.expireSec - w.curSec
	//如果任务已到期，直接返回待触发的任务事件
	if delay <= 0 {
		return []FireEvent{{ID: e.id, Gen: e.gen, FireTime: e.expireSec, Epoch: e.epoch}}
	}
	switch {
	case delay < secondSpan:
		//60秒内到期，放入秒级时间轮
		e.level = levelSecond
		e.slot = int(e.expireSec % 60)        //计算任务到期时间在秒级时间轮的槽位
		e.elem = w.second[e.slot].PushBack(e) //
	case delay < minuteSpan:
		//1小时内到期，放入分钟级时间轮
		e.level = levelMinute
		e.slot = int((e.expireSec / 60) % 60)
		e.elem = w.minute[e.slot].PushBack(e)
	case delay < hourSpan:
		//1天到期，放入时级时间轮
		e.level = levelHour
		e.slot = int((e.expireSec / 3600) % 24)
		e.elem = w.hour[e.slot].PushBack(e)
	default:
		//1天以上到期，放入堆级时间轮
		e.level = levelHeap
		heap.Push(&w.heap, e)
	}
	e.placed = true //任务已放入时间轮
	return nil
}

func (w *Wheel) detachLocked(e *timerEntry) {
	if !e.placed {
		return
	}
	switch e.level {
	case levelSecond:
		w.second[e.slot].Remove(e.elem)
	case levelMinute:
		w.minute[e.slot].Remove(e.elem)
	case levelHour:
		w.hour[e.slot].Remove(e.elem)
	case levelHeap:
		heap.Remove(&w.heap, e.heapIdx)
	}
	e.placed = false
	e.elem = nil
}

// run 启动推进循环。
//
// 相位对齐：time.Ticker 的相位由创建时刻决定，若直接用 NewTicker(1s)，任务
// 的触发延迟会恒等于进程启动时刻相对墙钟整秒的偏移（0~1s），而且这一偏移
// 在进程整个生命周期内固定不变。因此这里先等待到「下一个墙钟整秒边界」，
// 再启动 1 秒 Ticker，使每次 tick 都紧跟在整秒边界之后（误差为调度唤醒
// 抖动，通常亚毫秒级），从而把触发延迟从 [0,1s) 压缩到毫秒级。
//
// 边界等待期间的语义：
//   - 允许提前触发？不允许。对齐只会在整秒边界之后推进，advanceLocked 只触发
//     expireSec <= curSec 的任务，不会提前。
//   - 是否漏触发？不会。等待期间新增/已到期任务由 Add 直接产生 FireEvent，
//     其余任务在对齐后的第一次 advanceLocked 中补上（curSec 落后不超过 2 秒，
//     远小于 maxCatchupSteps）。
//   - Stop 与等待并发？waitForSecondBoundary 监听 stopCh，Stop 后立即退出，
//     且 Timer 通过 defer 释放，不留残余定时器与 goroutine。
func (w *Wheel) run(nowFn func() time.Time) {
	defer w.wg.Done()

	//等待到下一个墙钟整秒边界,确保时间轮在整秒边界上触发事件
	if !w.waitForSecondBoundary(nowFn) {
		return
	}
	// 对齐后的首次推进：补上等待期间（<1s）到期的任务。
	w.advanceAndEmit(nowFn)

	//ticker：每秒触发一次，用于检查任务是否到期并触发事件
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		//如果stopCh通道被关闭，说明时间轮已停止，退出循环
		case <-w.stopCh:
			return
			//如果ticker.C被触发，说明时间轮已到整秒边界，推进时间轮并触发到期事件
		case <-ticker.C:
			w.advanceAndEmit(nowFn)
		}
	}
}

// waitForSecondBoundary 等待到下一个墙钟整秒边界。返回 false 表示等待期间收到 Stop。
func (w *Wheel) waitForSecondBoundary(nowFn func() time.Time) bool {
	delay := time.Second - time.Duration(nowFn().Nanosecond())
	if delay <= 0 || delay > time.Second {
		// 恰好位于整秒边界（纳秒为 0）或时钟异常时，按整秒等待，避免 0 延迟忙等。
		delay = time.Second
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-w.stopCh:
		return false
	case <-timer.C:
		return true
	}
}

// advanceAndEmit 推进一次时间轮并发射到期事件。
func (w *Wheel) advanceAndEmit(nowFn func() time.Time) {
	w.mu.Lock()
	fired := w.advanceLocked(nowFn().Unix())
	w.mu.Unlock()
	//emit：将到期事件写入fireCh通道
	w.emit(fired)
}

// advanceLocked 推进时间轮到 nowSec，返回到期事件。调用方需持有 w.mu。
func (w *Wheel) advanceLocked(nowSec int64) []FireEvent {
	steps := nowSec - w.curSec //nowSec表示当前真实时间，w.curSec表示时间轮当前时间，steps表示需要推进的时间步数
	if steps < 0 {
		// 时钟回拨：不推进、不重复触发，等时钟追回后继续。
		return nil
	}
	if steps > maxCatchupSteps {
		// 时钟前跳超限：直接触发所有已到期任务，避免无限循环，也不静默丢弃。
		if w.onClockJump != nil {
			w.onClockJump(steps)
		}
		return w.fireAllDueLocked(nowSec)
	}
	var fired []FireEvent
	for i := int64(0); i < steps; i++ {
		fired = append(fired, w.tickOnce()...)
	}
	return fired
}

// fireAllDueLocked 触发所有到期任务并同步时间。调用方需持有 w.mu。
func (w *Wheel) fireAllDueLocked(nowSec int64) []FireEvent {
	var fired []FireEvent
	for id, e := range w.index {
		if e.expireSec <= nowSec {
			w.detachLocked(e) //从时间轮中移除任务
			fired = append(fired, FireEvent{ID: id, Gen: e.gen, FireTime: e.expireSec, Epoch: e.epoch})
		}
	}
	w.curSec = nowSec
	return fired
}

// tickOnce 推进 1 秒并处理到期/降级。调用方需持有 w.mu。
func (w *Wheel) tickOnce() []FireEvent {
	w.curSec++
	//sec表示当前时间轮时间
	sec := w.curSec

	var fired []FireEvent
	fired = append(fired, w.drainSlot(w.second[sec%60])...)

	if sec%60 == 0 {
		fired = append(fired, w.cascadeSlot(w.minute[(sec/60)%60])...)
	}
	if sec%3600 == 0 {
		fired = append(fired, w.cascadeSlot(w.hour[(sec/3600)%24])...)
	}
	if sec%60 == 0 {
		fired = append(fired, w.checkHeap()...)
	}
	return fired
}

// drainSlot 触发槽内全部任务。调用方需持有 w.mu。
func (w *Wheel) drainSlot(l *list.List) []FireEvent {
	var fired []FireEvent
	for e := l.Front(); e != nil; {
		next := e.Next()
		entry := e.Value.(*timerEntry)
		l.Remove(e)
		entry.placed = false
		entry.elem = nil
		fired = append(fired, FireEvent{ID: entry.id, Gen: entry.gen, FireTime: entry.expireSec, Epoch: entry.epoch})
		e = next
	}
	return fired
}

// cascadeSlot 将槽内任务降级到更细粒度轮。调用方需持有 w.mu。
func (w *Wheel) cascadeSlot(l *list.List) []FireEvent {
	var fired []FireEvent
	//Front()返回链表的第一个元素，即槽内第一个任务
	for e := l.Front(); e != nil; {
		//Next()返回链表的下一个元素，即槽内下一个任务
		next := e.Next()
		//entry表示当前任务
		entry := e.Value.(*timerEntry)
		//从链表中移除当前任务
		l.Remove(e)
		entry.placed = false
		entry.elem = nil
		//将任务添加到更细的时间轮中
		fired = append(fired, w.placeLocked(entry)...)
		e = next
	}
	return fired
}

// checkHeap 每分钟检查溢出堆顶，剩余时间进入时轮范围后降级。调用方需持有 w.mu。
func (w *Wheel) checkHeap() []FireEvent {
	var fired []FireEvent
	for w.heap.Len() > 0 {
		top := w.heap[0]
		//如果堆顶的任务时间减去时间轮当前时间，大于等于24小时，说明任务不可以降级到更细的时间轮
		if top.expireSec-w.curSec >= hourSpan {
			return fired
		}
		heap.Pop(&w.heap)
		top.placed = false
		fired = append(fired, w.placeLocked(top)...)
	}
	return fired
}

// emit 将触发事件写入触发通道，通道满时阻塞（背压，不丢弃）。
func (w *Wheel) emit(fired []FireEvent) {
	if len(fired) == 0 {
		return
	}
	w.mu.Lock()
	//onEmit是用户自定义的事件触发回调函数，用于在事件触发时进行自定义处理
	observe := w.onEmit
	w.mu.Unlock()
	for _, ev := range fired {
		//如果用户自定义了事件触发回调函数，调用回调函数
		if observe != nil {
			observe(ev, time.Since(time.Unix(ev.FireTime, 0)))
		}
		select {
		//如果fireCh通道未满，将事件写入通道
		case w.fireCh <- ev:
			//stopCh通道表示时间轮已停止，退出循环
		case <-w.stopCh:
			return
		}
	}
}
