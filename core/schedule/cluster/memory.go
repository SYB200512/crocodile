package cluster

import (
	"context"
	"math"
	"sort"
	"sync"
)

// MemoryCoordinator 是用于单元测试的内存 Coordinator 实现，
// 模拟成员注册/注销、Snapshot+Watch（含 Revision 与 Compaction）、
// FIFO 选主、Resign 与 Session 失效。
type MemoryCoordinator struct {
	mu          sync.Mutex
	prefix      string
	members     map[string]Member
	rev         int64
	compactRev  int64
	history     []memSnapshot
	notify      chan struct{}
	done        chan struct{}
	doneOnce    sync.Once
	shards      map[int]*memShard
	fenceTokens map[int]uint64
}

type memSnapshot struct {
	rev   int64
	items []Member
}

type memShard struct {
	leader  string
	waiters []*memWaiter
}

type memWaiter struct {
	value    string
	ready    chan struct{}
	promoted bool
}

// NewMemoryCoordinator 创建内存 Coordinator。
func NewMemoryCoordinator() *MemoryCoordinator {
	return &MemoryCoordinator{
		prefix:      defaultKeyPrefix,
		members:     make(map[string]Member),
		notify:      make(chan struct{}),
		done:        make(chan struct{}),
		shards:      make(map[int]*memShard),
		fenceTokens: make(map[int]uint64),
	}
}

func memKey(inst Member) string { return inst.NodeID + "/" + inst.InstanceID }

func (m *MemoryCoordinator) broadcastLocked() {
	m.rev++
	m.history = append(m.history, memSnapshot{rev: m.rev, items: m.sortedMembersLocked()})
	m.notifyLocked()
}

func (m *MemoryCoordinator) notifyLocked() {
	close(m.notify)
	m.notify = make(chan struct{})
}

func (m *MemoryCoordinator) sortedMembersLocked() []Member {
	out := make([]Member, 0, len(m.members))
	for _, v := range m.members {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].NodeID != out[j].NodeID {
			return out[i].NodeID < out[j].NodeID
		}
		return out[i].InstanceID < out[j].InstanceID
	})
	return out
}

func (m *MemoryCoordinator) Register(ctx context.Context, inst Member) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	select {
	case <-m.done:
		return ErrLeadershipLost
	default:
	}
	if _, exists := m.members[memKey(inst)]; !exists || m.members[memKey(inst)] != inst {
		m.members[memKey(inst)] = inst
		m.broadcastLocked()
	}
	return nil
}

// ExpireSession 模拟租约过期：关闭 SessionDone 并清空该实例的成员与领导权。
func (m *MemoryCoordinator) ExpireSession() {
	m.mu.Lock()
	m.doneOnce.Do(func() { close(m.done) })
	// 模拟租约撤销：所有由该 coordinator 负责的 leadership 失效。
	for _, sh := range m.shards {
		if sh.leader != "" {
			sh.leader = ""
			if len(sh.waiters) > 0 {
				m.promoteLocked(sh)
			} else {
				m.notifyLocked()
			}
		}
	}
	m.mu.Unlock()
}

func (m *MemoryCoordinator) Unregister(ctx context.Context, inst Member) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.members[memKey(inst)]; ok {
		delete(m.members, memKey(inst))
		m.broadcastLocked()
	}
	return nil
}

func (m *MemoryCoordinator) Snapshot(ctx context.Context) (MemberSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return MemberSnapshot{Members: m.sortedMembersLocked(), Revision: m.rev}, nil
}

func (m *MemoryCoordinator) SessionDone() <-chan struct{} { return m.done }

func (m *MemoryCoordinator) Close() error {
	m.doneOnce.Do(func() { close(m.done) })
	m.mu.Lock()
	for _, sh := range m.shards {
		if sh.leader != "" {
			sh.leader = ""
			if len(sh.waiters) > 0 {
				m.promoteLocked(sh)
			} else {
				m.notifyLocked()
			}
		}
	}
	m.mu.Unlock()
	return nil
}

func (m *MemoryCoordinator) Watch(ctx context.Context, fromRev int64) (<-chan MemberUpdate, error) {
	out := make(chan MemberUpdate, 64)
	go func() {
		defer close(out)
		last := fromRev
		for {
			m.mu.Lock()
			if last+1 <= m.compactRev {
				snap := MemberSnapshot{Members: m.sortedMembersLocked(), Revision: m.rev}
				last = m.rev
				ch := m.notify
				m.mu.Unlock()
				if !sendUpdate(ctx, m.done, out, MemberUpdate{Snapshot: snap, Reset: true}) {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-m.done:
					return
				case <-ch:
				}
				continue
			}
			var updates []MemberUpdate
			for _, h := range m.history {
				if h.rev > last {
					updates = append(updates, MemberUpdate{
						Snapshot: MemberSnapshot{Members: append([]Member(nil), h.items...), Revision: h.rev},
					})
					last = h.rev
				}
			}
			ch := m.notify
			m.mu.Unlock()
			for _, u := range updates {
				if !sendUpdate(ctx, m.done, out, u) {
					return
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-m.done:
				return
			case <-ch:
			}
		}
	}()
	return out, nil
}

// AdvanceRevision 模拟无关 Key 写入导致 etcd Revision 前进。
func (m *MemoryCoordinator) AdvanceRevision() {
	m.mu.Lock()
	m.rev++
	m.mu.Unlock()
}

// Compact 模拟 etcd 压缩历史版本，使较旧 fromRev 的 Watch 触发 Reset。
func (m *MemoryCoordinator) Compact() {
	m.mu.Lock()
	m.compactRev = m.rev
	m.notifyLocked()
	m.mu.Unlock()
}

func (m *MemoryCoordinator) shardLocked(id int) *memShard {
	sh, ok := m.shards[id]
	if !ok {
		sh = &memShard{}
		m.shards[id] = sh
	}
	return sh
}

func (m *MemoryCoordinator) promoteLocked(sh *memShard) {
	if sh.leader != "" || len(sh.waiters) == 0 {
		return
	}
	w := sh.waiters[0]
	sh.waiters = sh.waiters[1:]
	sh.leader = w.value
	w.promoted = true
	close(w.ready)
	// 唤醒领导权观察者；不增加成员 revision
	m.notifyLocked()
}

// NewElection 创建内存 Election。
func (m *MemoryCoordinator) NewElection(shardID int) ShardElection {
	return &memElection{c: m, shardID: shardID}
}

type memElection struct {
	c       *MemoryCoordinator
	shardID int
	value   string
}

func (e *memElection) Campaign(ctx context.Context, value string) error {
	c := e.c
	e.value = value
	c.mu.Lock()
	sh := c.shardLocked(e.shardID)
	if sh.leader == value {
		c.mu.Unlock()
		return nil
	}
	if sh.leader == "" && len(sh.waiters) == 0 {
		sh.leader = value
		close(c.notify)
		c.notify = make(chan struct{})
		c.mu.Unlock()
		return nil
	}
	w := &memWaiter{value: value, ready: make(chan struct{})}
	sh.waiters = append(sh.waiters, w)
	c.mu.Unlock()
	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		if w.promoted {
			c.mu.Unlock()
			return nil
		}
		for i, x := range sh.waiters {
			if x == w {
				sh.waiters = append(sh.waiters[:i], sh.waiters[i+1:]...)
				break
			}
		}
		c.mu.Unlock()
		return ctx.Err()
	case <-c.done:
		c.mu.Lock()
		if w.promoted {
			sh.leader = ""
			c.promoteLocked(sh)
			c.mu.Unlock()
			return ErrLeadershipLost
		}
		for i, x := range sh.waiters {
			if x == w {
				sh.waiters = append(sh.waiters[:i], sh.waiters[i+1:]...)
				break
			}
		}
		c.mu.Unlock()
		return ErrLeadershipLost
	}
}

func (e *memElection) Resign(ctx context.Context) error {
	c := e.c
	c.mu.Lock()
	defer c.mu.Unlock()
	sh := c.shardLocked(e.shardID)
	if sh.leader == e.value {
		sh.leader = ""
		if len(sh.waiters) > 0 {
			c.promoteLocked(sh)
		} else {
			c.notifyLocked()
		}
	}
	return nil
}

func (e *memElection) WatchLeadership(ctx context.Context, value string) error {
	c := e.c
	for {
		c.mu.Lock()
		sh := c.shardLocked(e.shardID)
		if sh.leader != value {
			c.mu.Unlock()
			return ErrLeadershipLost
		}
		ch := c.notify
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			return ErrLeadershipLost
		case <-ch:
		}
	}
}

func (e *memElection) AllocateFenceToken(ctx context.Context) (uint64, error) {
	c := e.c
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.done:
		return 0, ErrLeadershipLost
	default:
	}
	sh := c.shardLocked(e.shardID)
	if e.value == "" || sh.leader != e.value {
		return 0, ErrLeadershipLost
	}
	old := c.fenceTokens[e.shardID]
	if old == math.MaxUint64 {
		return 0, ErrFenceTokenOverflow
	}
	next := old + 1
	c.fenceTokens[e.shardID] = next
	return next, nil
}

func (e *memElection) ConfirmLeadership(ctx context.Context, value string) error {
	c := e.c
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.done:
		return ErrLeadershipLost
	default:
	}
	sh := c.shardLocked(e.shardID)
	if sh.leader == value && e.value == value {
		return nil
	}
	return ErrLeadershipLost
}

// Leadership 测试辅助：查询当前 leader。
func (m *MemoryCoordinator) Leadership(shardID int) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sh, ok := m.shards[shardID]; ok {
		return sh.leader
	}
	return ""
}
