package schedule

import (
	"context"
	"database/sql"
	"math"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/schedule/cluster"
	"github.com/labulaka521/crocodile/core/schedule/shard"
	"github.com/labulaka521/crocodile/core/utils/define"
)

// ---------- fake cluster（支持多实例、同一实例独立 Session、可注入控制钩子） ----------

type fakeResignCall struct {
	shardID     int
	value       string
	hasDeadline bool
	ctxErr      error
	deadlineIn  time.Duration
}

type fakeMemberEntry struct {
	inst  cluster.Member
	owner *fakeCoordinator
}

type fakeCluster struct {
	mu          sync.Mutex
	members     map[string]fakeMemberEntry
	rev         int64
	notify      chan struct{}
	shards      map[int]*fakeShardState
	fenceTokens map[int]uint64

	campaignHook      func(e *fakeElection, ctx context.Context, value string) error
	resignHook        func(e *fakeElection, ctx context.Context) error
	watchHook         func(e *fakeElection, ctx context.Context, value string) error
	allocateFenceHook func(e *fakeElection, ctx context.Context) (uint64, error)
	confirmHook       func(e *fakeElection, ctx context.Context, value string) error
	resignCalls       []fakeResignCall
}

type fakeShardState struct {
	leader  *fakeElection
	waiters []*fakeElection
}

type fakeElection struct {
	owner    *fakeCoordinator
	shardID  int
	value    string
	promoted chan struct{}
}

type fakeCoordinator struct {
	c         *fakeCluster
	done      chan struct{}
	doneOnce  sync.Once
	mu        sync.Mutex
	closed    bool
	elections map[*fakeElection]struct{}
	keys      map[string]cluster.Member
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{
		members:     make(map[string]fakeMemberEntry),
		notify:      make(chan struct{}),
		shards:      make(map[int]*fakeShardState),
		fenceTokens: make(map[int]uint64),
	}
}

func (c *fakeCluster) notifyLocked() {
	close(c.notify)
	c.notify = make(chan struct{})
}

func (c *fakeCluster) sortedMembersLocked() []cluster.Member {
	out := make([]cluster.Member, 0, len(c.members))
	for _, e := range c.members {
		out = append(out, e.inst)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].NodeID != out[j].NodeID {
			return out[i].NodeID < out[j].NodeID
		}
		return out[i].InstanceID < out[j].InstanceID
	})
	return out
}

func (c *fakeCluster) shardLocked(id int) *fakeShardState {
	sh, ok := c.shards[id]
	if !ok {
		sh = &fakeShardState{}
		c.shards[id] = sh
	}
	return sh
}

func (c *fakeCluster) promoteLocked(sh *fakeShardState) {
	for len(sh.waiters) > 0 {
		nxt := sh.waiters[0]
		sh.waiters = sh.waiters[1:]
		if nxt.owner.isClosed() {
			continue
		}
		sh.leader = nxt
		select {
		case nxt.promoted <- struct{}{}:
		default:
		}
		return
	}
}

func (c *fakeCluster) newCoordinator() *fakeCoordinator {
	return &fakeCoordinator{
		c:         c,
		done:      make(chan struct{}),
		elections: make(map[*fakeElection]struct{}),
		keys:      make(map[string]cluster.Member),
	}
}

func fakeMemberKey(nodeID, instanceID string) string { return nodeID + "/" + instanceID }

func (c *fakeCoordinator) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakeCoordinator) Register(ctx context.Context, inst cluster.Member) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return cluster.ErrLeadershipLost
	}
	key := fakeMemberKey(inst.NodeID, inst.InstanceID)
	c.keys[key] = inst
	c.mu.Unlock()

	cl := c.c
	cl.mu.Lock()
	defer cl.mu.Unlock()
	if e, ok := cl.members[key]; ok && e.inst == inst && e.owner == c {
		return nil
	}
	cl.members[key] = fakeMemberEntry{inst: inst, owner: c}
	cl.rev++
	cl.notifyLocked()
	return nil
}

func (c *fakeCoordinator) Unregister(ctx context.Context, inst cluster.Member) error {
	key := fakeMemberKey(inst.NodeID, inst.InstanceID)
	c.mu.Lock()
	delete(c.keys, key)
	c.mu.Unlock()
	cl := c.c
	cl.mu.Lock()
	if e, ok := cl.members[key]; ok && e.owner == c {
		delete(cl.members, key)
		cl.rev++
		cl.notifyLocked()
	}
	cl.mu.Unlock()
	return nil
}

func (c *fakeCoordinator) Snapshot(ctx context.Context) (cluster.MemberSnapshot, error) {
	cl := c.c
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cluster.MemberSnapshot{Members: cl.sortedMembersLocked(), Revision: cl.rev}, nil
}

func (c *fakeCoordinator) Watch(ctx context.Context, fromRev int64) (<-chan cluster.MemberUpdate, error) {
	out := make(chan cluster.MemberUpdate, 64)
	go func() {
		defer close(out)
		last := fromRev
		for {
			cl := c.c
			cl.mu.Lock()
			if cl.rev > last {
				snap := cluster.MemberSnapshot{Members: cl.sortedMembersLocked(), Revision: cl.rev}
				last = cl.rev
				cl.mu.Unlock()
				select {
				case out <- cluster.MemberUpdate{Snapshot: snap}:
				case <-ctx.Done():
					return
				}
				continue
			}
			notify := cl.notify
			cl.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-notify:
			}
		}
	}()
	return out, nil
}

func (c *fakeCoordinator) SessionDone() <-chan struct{} { return c.done }

func (c *fakeCoordinator) expireSession() { c.closeSession() }

func (c *fakeCoordinator) Close() error {
	c.closeSession()
	return nil
}

func (c *fakeCoordinator) closeSession() {
	c.doneOnce.Do(func() { close(c.done) })
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	keys := make(map[string]cluster.Member, len(c.keys))
	for k, v := range c.keys {
		keys[k] = v
	}
	c.keys = make(map[string]cluster.Member)
	els := make(map[*fakeElection]struct{}, len(c.elections))
	for e := range c.elections {
		els[e] = struct{}{}
	}
	c.mu.Unlock()

	cl := c.c
	cl.mu.Lock()
	removed := false
	for key, inst := range keys {
		if e, ok := cl.members[key]; ok && e.owner == c && e.inst == inst {
			delete(cl.members, key)
			removed = true
		}
	}
	if removed {
		cl.rev++
	}
	for _, sh := range cl.shards {
		// 先移除该 Session 下仍在等待的 Campaign，再按需提升其他实例。
		kept := sh.waiters[:0]
		for _, w := range sh.waiters {
			if !w.owner.isClosed() {
				kept = append(kept, w)
			}
		}
		sh.waiters = kept
		if sh.leader != nil && sh.leader.owner == c {
			sh.leader = nil
			cl.promoteLocked(sh)
		}
	}
	cl.notifyLocked()
	cl.mu.Unlock()
}

func (c *fakeCoordinator) NewElection(shardID int) cluster.ShardElection {
	e := &fakeElection{owner: c, shardID: shardID, promoted: make(chan struct{}, 1)}
	c.mu.Lock()
	if !c.closed {
		c.elections[e] = struct{}{}
	}
	c.mu.Unlock()
	return e
}

func (e *fakeElection) becomeLeader(value string) {
	cl := e.owner.c
	cl.mu.Lock()
	e.value = value
	sh := cl.shardLocked(e.shardID)
	if sh.leader == nil {
		sh.leader = e
	}
	cl.notifyLocked()
	cl.mu.Unlock()
}

func (e *fakeElection) removeWaiter() {
	cl := e.owner.c
	cl.mu.Lock()
	sh := cl.shardLocked(e.shardID)
	kept := sh.waiters[:0]
	for _, w := range sh.waiters {
		if w != e {
			kept = append(kept, w)
		}
	}
	sh.waiters = kept
	cl.mu.Unlock()
}

func (e *fakeElection) Campaign(ctx context.Context, value string) error {
	cl := e.owner.c
	cl.mu.Lock()
	hook := cl.campaignHook
	cl.mu.Unlock()
	if hook != nil {
		return hook(e, ctx, value)
	}
	return e.defaultCampaign(ctx, value)
}

func (e *fakeElection) defaultCampaign(ctx context.Context, value string) error {
	if e.owner.isClosed() {
		return cluster.ErrLeadershipLost
	}
	cl := e.owner.c
	cl.mu.Lock()
	if e.owner.isClosed() {
		cl.mu.Unlock()
		return cluster.ErrLeadershipLost
	}
	e.value = value
	sh := cl.shardLocked(e.shardID)
	if sh.leader == nil {
		sh.leader = e
		cl.notifyLocked()
		cl.mu.Unlock()
		return nil
	}
	sh.waiters = append(sh.waiters, e)
	cl.mu.Unlock()
	select {
	case <-ctx.Done():
		e.removeWaiter()
		return ctx.Err()
	case <-e.promoted:
		return nil
	case <-e.owner.done:
		e.removeWaiter()
		return cluster.ErrLeadershipLost
	}
}

func (e *fakeElection) Resign(ctx context.Context) error {
	cl := e.owner.c
	cl.mu.Lock()
	_, hasDL := ctx.Deadline()
	call := fakeResignCall{
		shardID:     e.shardID,
		value:       e.value,
		hasDeadline: hasDL,
		ctxErr:      ctx.Err(),
	}
	if hasDL {
		if dl, ok := ctx.Deadline(); ok {
			call.deadlineIn = time.Until(dl)
		}
	}
	cl.resignCalls = append(cl.resignCalls, call)
	hook := cl.resignHook
	cl.mu.Unlock()
	if hook != nil {
		return hook(e, ctx)
	}
	return e.defaultResign(ctx)
}

func (e *fakeElection) defaultResign(ctx context.Context) error {
	cl := e.owner.c
	cl.mu.Lock()
	defer cl.mu.Unlock()
	sh := cl.shardLocked(e.shardID)
	if sh.leader == e {
		sh.leader = nil
		cl.promoteLocked(sh)
		cl.notifyLocked()
	}
	return nil
}

func (e *fakeElection) WatchLeadership(ctx context.Context, value string) error {
	cl := e.owner.c
	cl.mu.Lock()
	hook := cl.watchHook
	cl.mu.Unlock()
	if hook != nil {
		return hook(e, ctx, value)
	}
	for {
		cl.mu.Lock()
		sh := cl.shardLocked(e.shardID)
		ok := sh.leader == e && e.value == value
		notify := cl.notify
		cl.mu.Unlock()
		if !ok {
			return cluster.ErrLeadershipLost
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-e.owner.done:
			return cluster.ErrLeadershipLost
		case <-notify:
		}
	}
}

func (e *fakeElection) AllocateFenceToken(ctx context.Context) (uint64, error) {
	cl := e.owner.c
	cl.mu.Lock()
	hook := cl.allocateFenceHook
	cl.mu.Unlock()
	if hook != nil {
		return hook(e, ctx)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if e.owner.isClosed() {
		return 0, cluster.ErrLeadershipLost
	}
	cl.mu.Lock()
	defer cl.mu.Unlock()
	sh := cl.shardLocked(e.shardID)
	if e.value == "" || sh.leader != e {
		return 0, cluster.ErrLeadershipLost
	}
	old := cl.fenceTokens[e.shardID]
	if old == math.MaxUint64 {
		return 0, cluster.ErrFenceTokenOverflow
	}
	next := old + 1
	cl.fenceTokens[e.shardID] = next
	return next, nil
}

func (e *fakeElection) ConfirmLeadership(ctx context.Context, value string) error {
	cl := e.owner.c
	cl.mu.Lock()
	hook := cl.confirmHook
	cl.mu.Unlock()
	if hook != nil {
		return hook(e, ctx, value)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.owner.isClosed() {
		return cluster.ErrLeadershipLost
	}
	cl.mu.Lock()
	defer cl.mu.Unlock()
	sh := cl.shardLocked(e.shardID)
	if sh.leader != e || e.value != value {
		return cluster.ErrLeadershipLost
	}
	return nil
}

func (c *fakeCluster) resignSnapshot() []fakeResignCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]fakeResignCall, len(c.resignCalls))
	copy(out, c.resignCalls)
	return out
}

func (c *fakeCluster) leadershipValue(shardID int) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if sh, ok := c.shards[shardID]; ok && sh.leader != nil {
		return sh.leader.value
	}
	return ""
}

func (c *fakeCluster) hasWaiter(shardID int, value string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	sh, ok := c.shards[shardID]
	if !ok {
		return false
	}
	for _, w := range sh.waiters {
		if w.value == value {
			return true
		}
	}
	return false
}

func (c *fakeCluster) revokeLeadership(shardID int) {
	c.mu.Lock()
	if sh, ok := c.shards[shardID]; ok && sh.leader != nil {
		sh.leader = nil
		c.promoteLocked(sh)
		c.notifyLocked()
	}
	c.mu.Unlock()
}

// ---------- fake taskSource ----------

type fakeSource struct {
	mu        sync.Mutex
	tasks     map[string]define.GetTask
	loadCalls int
	getCalls  []string
	loadHook  func(ctx context.Context, call int) ([]define.GetTask, error)
	getHook   func(ctx context.Context, id string) (*define.GetTask, error)
}

func mkTask(id, cron string) define.GetTask {
	return define.GetTask{
		Common:   define.Common{ID: id, Name: id},
		Cronexpr: cron,
		Run:      true,
	}
}

func newFakeSource(ids ...string) *fakeSource {
	f := &fakeSource{tasks: make(map[string]define.GetTask)}
	for _, id := range ids {
		f.tasks[id] = mkTask(id, testCron)
	}
	return f
}

func (f *fakeSource) setTask(id, cron string) {
	f.mu.Lock()
	f.tasks[id] = mkTask(id, cron)
	f.mu.Unlock()
}

func (f *fakeSource) deleteTask(id string) {
	f.mu.Lock()
	delete(f.tasks, id)
	f.mu.Unlock()
}

func (f *fakeSource) snapshotTasks() ([]define.GetTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]define.GetTask, 0, len(f.tasks))
	for _, t := range f.tasks {
		out = append(out, t)
	}
	return out, nil
}

func (f *fakeSource) setLoadHook(h func(ctx context.Context, call int) ([]define.GetTask, error)) {
	f.mu.Lock()
	f.loadHook = h
	f.mu.Unlock()
}

func (f *fakeSource) setGetHook(h func(ctx context.Context, id string) (*define.GetTask, error)) {
	f.mu.Lock()
	f.getHook = h
	f.mu.Unlock()
}

func (f *fakeSource) LoadAll(ctx context.Context) ([]define.GetTask, error) {
	f.mu.Lock()
	f.loadCalls++
	call := f.loadCalls
	hook := f.loadHook
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, call)
	}
	return f.snapshotTasks()
}

func (f *fakeSource) GetByID(ctx context.Context, id string) (*define.GetTask, error) {
	f.mu.Lock()
	f.getCalls = append(f.getCalls, id)
	hook := f.getHook
	tk, ok := f.tasks[id]
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, id)
	}
	if !ok {
		return nil, define.ErrNotExist{Value: id}
	}
	tcopy := tk
	return &tcopy, nil
}

// ---------- fake shard fence repo ----------

type fakeFenceRepo struct {
	mu           sync.Mutex
	tokens       map[int]uint64
	activateErr  error
	activateHook func(ctx context.Context, shardID int, token uint64, ownerNode, ownerInstance string) (bool, error)
	activations  []fakeFenceActivation
}

type fakeFenceActivation struct {
	ShardID       int
	Token         uint64
	OwnerNode     string
	OwnerInstance string
}

func newFakeFenceRepo() *fakeFenceRepo {
	return &fakeFenceRepo{tokens: make(map[int]uint64)}
}

func (r *fakeFenceRepo) Activate(ctx context.Context, shardID int, token uint64, ownerNode, ownerInstance string) (bool, error) {
	r.mu.Lock()
	hook := r.activateHook
	err := r.activateErr
	r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if hook != nil {
		ok, herr := hook(ctx, shardID, token, ownerNode, ownerInstance)
		if herr == nil && ok {
			r.mu.Lock()
			r.activations = append(r.activations, fakeFenceActivation{shardID, token, ownerNode, ownerInstance})
			r.mu.Unlock()
		}
		return ok, herr
	}
	if err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if token <= r.tokens[shardID] {
		return false, nil
	}
	r.tokens[shardID] = token
	r.activations = append(r.activations, fakeFenceActivation{shardID, token, ownerNode, ownerInstance})
	return true, nil
}

func (r *fakeFenceRepo) Get(ctx context.Context, shardID int) (*execution.ShardFence, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	token := r.tokens[shardID]
	if token == 0 {
		return nil, execution.ErrNotFound
	}
	return &execution.ShardFence{ShardID: shardID, CurrentToken: token}, nil
}

func (r *fakeFenceRepo) LockAndCheck(ctx context.Context, tx *sql.Tx, shardID int, token uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	current := r.tokens[shardID]
	if token < current {
		return execution.ErrStaleFencingToken
	}
	if token > current {
		return execution.ErrTokenNotActive
	}
	return nil
}

func (r *fakeFenceRepo) currentToken(shardID int) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tokens[shardID]
}

func (r *fakeFenceRepo) snapshotActivations() []fakeFenceActivation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]fakeFenceActivation(nil), r.activations...)
}

// ---------- harness ----------

func newOwnNodeWithCoord(t *testing.T, cl *fakeCluster, coord *fakeCoordinator,
	nodeID, instanceID string, src taskSource, modify func(*ownConfig)) (*cacheSchedule2, *ownershipManager, *fakeCoordinator) {
	t.Helper()
	s := newTestSchedule()
	s.nodeID = nodeID
	cfg := ownConfig{
		nodeID:        nodeID,
		instanceID:    instanceID,
		shardCount:    256,
		nodeVirtuals:  100,
		source:        src,
		resignTimeout: 200 * time.Millisecond,
		fenceRepo:     newFakeFenceRepo(),
		coordFactory: func() (cluster.Coordinator, error) {
			return cl.newCoordinator(), nil
		},
	}
	if modify != nil {
		modify(&cfg)
	}
	member := cluster.Member{NodeID: nodeID, InstanceID: instanceID}
	if err := coord.Register(context.Background(), member); err != nil {
		t.Fatalf("register member failed: %v", err)
	}
	snap, err := coord.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}
	m := newOwnershipManager(s, cfg, coord, snap)
	s.own = m
	m.Start()
	t.Cleanup(func() { s.Shutdown() })
	return s, m, coord
}

func newOwnNode(t *testing.T, cl *fakeCluster, nodeID, instanceID string, src taskSource, modify func(*ownConfig)) (*cacheSchedule2, *ownershipManager, *fakeCoordinator) {
	t.Helper()
	return newOwnNodeWithCoord(t, cl, cl.newCoordinator(), nodeID, instanceID, src, modify)
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", desc)
}

func ptrTask(t define.GetTask) *define.GetTask { return &t }

func shardIDOf(nodeID string, nodes []string, taskID string) int {
	sh, err := shard.NewSharder(shard.Config{
		NodeID:       nodeID,
		Nodes:        nodes,
		ShardCount:   256,
		NodeVirtuals: 100,
	})
	if err != nil {
		panic(err)
	}
	return sh.ShardOf(taskID)
}

func taskCron(s *cacheSchedule2, id string) (string, bool) {
	tk, ok := s.gettask(id)
	if !ok {
		return "", false
	}
	return tk.cronexpr, true
}
