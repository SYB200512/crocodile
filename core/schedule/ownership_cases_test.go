package schedule

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/core/schedule/cluster"
	"github.com/labulaka521/crocodile/core/schedule/shard"
	"github.com/labulaka521/crocodile/core/schedule/wheel"
	"github.com/labulaka521/crocodile/core/utils/define"
)

const changedCron = "0 0 0 2 1 * *"

// idsWithSameShard 生成 n 个与 base 位于同一 Shard 的任务 ID。
func idsWithSameShard(nodeID string, nodes []string, base string, n int) []string {
	target := shardIDOf(nodeID, nodes, base)
	out := make([]string, 0, n)
	for i := 0; len(out) < n; i++ {
		id := fmt.Sprintf("cand-%s-%d", base, i)
		if id == base {
			continue
		}
		if shardIDOf(nodeID, nodes, id) == target {
			out = append(out, id)
		}
	}
	return out
}

// TestOwnershipCampaignSuccessSessionLostReconnect 覆盖：
// Campaign 成功后 Session 失效 → 暂停/清空 → 重连/递增 Generation → 重新加载 → Epoch 变化。
func TestOwnershipCampaignSuccessSessionLostReconnect(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1", "task-2")
	reconnectGate := make(chan struct{})
	var firstReconnect int32 = 1
	s, m, c1 := newOwnNode(t, cl, "node-1", "inst-1", src, func(cfg *ownConfig) {
		baseFactory := cfg.coordFactory
		cfg.coordFactory = func() (cluster.Coordinator, error) {
			if atomic.CompareAndSwapInt32(&firstReconnect, 1, 0) {
				<-reconnectGate
			}
			return baseFactory()
		}
	})

	waitFor(t, 5*time.Second, "initial owned shards", func() bool {
		if !m.isOwnedShard("task-1") || !m.isOwnedShard("task-2") {
			return false
		}
		_, ok1 := s.GetTask("task-1")
		_, ok2 := s.GetTask("task-2")
		return ok1 && ok2
	})
	sid := m.currentSharderSnapshot().ShardOf("task-1")
	ins := m.inspect(sid)
	if ins.state != shardOwned || !ins.leadership || !ins.owned || ins.epoch == 0 {
		t.Fatalf("unexpected owned state: %+v", ins)
	}
	oldEpoch, oldGen := ins.epoch, ins.sessionGen
	if !m.fireValid(wheel.FireEvent{ID: "task-1", Epoch: oldEpoch}) {
		t.Fatalf("fire with current epoch should be valid")
	}
	if m.fireValid(wheel.FireEvent{ID: "task-1", Epoch: oldEpoch + 1}) {
		t.Fatalf("fire with wrong epoch should be rejected")
	}

	// 模拟 etcd Session 租约失效。
	c1.expireSession()
	waitFor(t, 5*time.Second, "paused and cleared after session lost", func() bool {
		cur := m.inspect(sid)
		_, exists := s.GetTask("task-1")
		return cur.paused && cur.state == shardUnowned && !cur.owned && !cur.leadership && !exists
	})
	if m.isOwnedShard("task-1") || m.fireValid(wheel.FireEvent{ID: "task-1", Epoch: oldEpoch}) {
		t.Fatalf("paused manager must reject owned/fire")
	}

	// 重连后 Generation 递增，重新选主并加载任务。
	close(reconnectGate)
	waitFor(t, 8*time.Second, "reconnected and owned again", func() bool {
		cur := m.inspect(sid)
		if cur.sessionGen <= oldGen || cur.paused || cur.state != shardOwned || !cur.owned {
			return false
		}
		_, exists := s.GetTask("task-1")
		return exists
	})
	cur := m.inspect(sid)
	if cur.epoch <= oldEpoch {
		t.Fatalf("epoch should increase after re-acquire: old=%d new=%d", oldEpoch, cur.epoch)
	}
	if m.fireValid(wheel.FireEvent{ID: "task-1", Epoch: oldEpoch}) {
		t.Fatalf("old epoch fire must be rejected after reconnect")
	}
	if !m.fireValid(wheel.FireEvent{ID: "task-1", Epoch: cur.epoch}) {
		t.Fatalf("new epoch fire should be valid")
	}
}

// TestOwnershipShutdownLateCampaignSuccessResigns 覆盖：
// Shutdown(Closing) 期间被取消的 Campaign 迟到成功，必须用独立超时 Context Resign，
// 且 Shutdown 要等待该 Resign 完成，不能进入 Loading/Owned。
func TestOwnershipShutdownLateCampaignSuccessResigns(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	target := shardIDOf("node-1", []string{"node-1"}, "task-1")
	started := make(chan struct{})
	var once bool
	gate := make(chan struct{})
	cl.campaignHook = func(e *fakeElection, ctx context.Context, value string) error {
		if e.shardID == target {
			if !once {
				once = true
				close(started)
			}
			<-gate // 故意忽略 ctx 取消，模拟 Campaign 取消后迟到成功
			e.becomeLeader(value)
			return nil
		}
		return e.defaultCampaign(ctx, value)
	}
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	<-started
	waitFor(t, 2*time.Second, "other campaigns settled", func() bool {
		return m.inspect(target).activeCampaign == 1
	})

	done := make(chan struct{})
	go func() {
		s.Shutdown()
		close(done)
	}()
	waitFor(t, 2*time.Second, "closing entered", func() bool {
		return m.inspect(target).closing
	})
	select {
	case <-done:
		t.Fatalf("shutdown must wait for pending campaign")
	case <-time.After(50 * time.Millisecond):
	}

	close(gate)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("shutdown did not complete after late campaign returned")
	}
	calls := cl.resignSnapshot()
	found := false
	for _, c := range calls {
		if c.shardID == target && c.hasDeadline && c.ctxErr == nil && c.deadlineIn > 0 && c.deadlineIn <= 250*time.Millisecond {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected late campaign success to trigger Resign with independent deadline ctx, calls=%+v", calls)
	}
	if _, ok := s.GetTask("task-1"); ok {
		t.Fatalf("task must not be loaded during closing")
	}
	if cl.leadershipValue(target) != "" {
		t.Fatalf("leadership should be released by Resign, got %q", cl.leadershipValue(target))
	}
}

// TestOwnershipCancelledCampaignLateSuccessResigns 覆盖：
// 成员变化导致 Campaign 被取消且 campaignAttempt 失效后，旧 Campaign 迟到成功必须 Resign，不能进入 Loading。
func TestOwnershipCancelledCampaignLateSuccessResigns(t *testing.T) {
	cl := newFakeCluster()
	// 找一个加入 node-2 后不再归 node-1 的 shard。
	target := -1
	baseID := ""
	shSingle := newTestSharder(t, "node-1", []string{"node-1"})
	shTwo := newTestSharder(t, "node-1", []string{"node-1", "node-2"})
	for i := 0; i < 2000; i++ {
		id := fmt.Sprintf("probe-%d", i)
		sid := shSingle.ShardOf(id)
		if shSingle.IsOwnedShard(sid) && !shTwo.IsOwnedShard(sid) {
			target = sid
			baseID = id
			break
		}
	}
	if target < 0 {
		t.Fatalf("failed to find shard moving away from node-1")
	}
	// 重新按找到的 baseID 计算 target。
	target = shSingle.ShardOf(baseID)
	src := newFakeSource(baseID)
	started := make(chan struct{})
	var once bool
	gate := make(chan struct{})
	cl.campaignHook = func(e *fakeElection, ctx context.Context, value string) error {
		if e.shardID == target {
			if !once {
				once = true
				close(started)
			}
			<-gate
			e.becomeLeader(value)
			return nil
		}
		return e.defaultCampaign(ctx, value)
	}
	_, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	<-started

	dummy := cl.newCoordinator()
	if err := dummy.Register(context.Background(), cluster.Member{NodeID: "node-2", InstanceID: "inst-2"}); err != nil {
		t.Fatalf("register node-2 failed: %v", err)
	}
	defer dummy.Close()

	// 成员变化后 target 不再 desired，正在进行的 Campaign 被取消且 campaignAttempt 递增。
	waitFor(t, 3*time.Second, "target shard released during campaigning", func() bool {
		cur := m.inspect(target)
		return cur.state == shardUnowned && !cur.desired && !cur.leadership
	})
	close(gate)
	waitFor(t, 3*time.Second, "late campaign success resigns", func() bool {
		for _, c := range cl.resignSnapshot() {
			if c.shardID == target && c.hasDeadline && c.ctxErr == nil {
				return true
			}
		}
		return false
	})
	cur := m.inspect(target)
	if cur.state != shardUnowned || cur.owned || cur.leadership {
		t.Fatalf("stale campaign result must not enter Loading/Owned: %+v", cur)
	}
	if cur.pending != 0 {
		t.Fatalf("unexpected pending events: %d", cur.pending)
	}
}

func newTestSharder(t *testing.T, nodeID string, nodes []string) *shard.Sharder {
	t.Helper()
	sh, err := shard.NewSharder(shard.Config{
		NodeID:       nodeID,
		Nodes:        nodes,
		ShardCount:   256,
		NodeVirtuals: 100,
	})
	if err != nil {
		t.Fatalf("new sharder failed: %v", err)
	}
	return sh
}

// TestOwnershipStaleAsyncResultsIgnored 覆盖：
// 旧 campaignAttempt、旧 sessionGeneration、旧 loadAttempt 与旧 seq 的异步结果都不能修改当前状态。
func TestOwnershipStaleAsyncResultsIgnored(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	waitFor(t, 5*time.Second, "owned", func() bool {
		_, ok := s.GetTask("task-1")
		return ok && m.isOwnedShard("task-1")
	})
	sid := m.currentSharderSnapshot().ShardOf("task-1")
	waitFor(t, 3*time.Second, "campaigns settled", func() bool {
		return m.inspect(sid).activeCampaign == 0
	})
	ins := m.inspect(sid)
	if ins.state != shardOwned {
		t.Fatalf("expect owned, got %+v", ins)
	}
	staleEl := cl.newCoordinator().NewElection(sid)

	// 旧 campaignAttempt 结果。
	m.post(ownEvent{kind: evCampaignResult, shardID: sid, campaignAttempt: 0, sessionGen: ins.sessionGen, election: staleEl})
	// 旧 sessionGeneration 的 Campaign 结果。
	m.post(ownEvent{kind: evCampaignResult, shardID: sid, campaignAttempt: ins.campaignAttempt, sessionGen: ins.sessionGen - 1, election: staleEl})
	// 旧 sessionGeneration 的加载结果。
	m.post(ownEvent{kind: evLoadResult, batch: &loadResult{
		requests: []loadRequest{{
			shardID: sid, loadAttempt: ins.loadAttempt, sessionGen: ins.sessionGen - 1,
			epoch: ins.epoch, sharder: m.currentSharderSnapshot(),
		}},
		grouped: map[loadKey][]define.GetTask{
			{shardID: sid, loadAttempt: ins.loadAttempt}: {mkTask("bogus-load", testCron)},
		},
		sessionGen: ins.sessionGen - 1,
	}})
	// 当前 Generation 但错误 loadAttempt 的加载结果（当前不在 Loading，必须丢弃）。
	m.post(ownEvent{kind: evLoadResult, batch: &loadResult{
		requests: []loadRequest{{
			shardID: sid, loadAttempt: ins.loadAttempt + 100, sessionGen: ins.sessionGen,
			epoch: ins.epoch, sharder: m.currentSharderSnapshot(),
		}},
		grouped: map[loadKey][]define.GetTask{
			{shardID: sid, loadAttempt: ins.loadAttempt + 100}: {mkTask("bogus-attempt", testCron)},
		},
		sessionGen: ins.sessionGen,
	}})
	// 旧 sessionGeneration 的 replay 结果。
	staleReq := queryRequest{
		kind: queryReplay, sessionGen: ins.sessionGen - 1, shardID: sid,
		epoch: ins.epoch, loadAttempt: ins.loadAttempt,
	}
	m.post(ownEvent{kind: evQueryResult, req: staleReq, res: &queryResult{
		req: staleReq, finalTasks: map[string]define.GetTask{
			"bogus-replay": mkTask("bogus-replay", testCron),
		},
	}})
	// 旧 taskSeq 的 queryTask 迟到结果。
	staleTaskReq := queryRequest{
		kind: queryTask, sessionGen: ins.sessionGen, shardID: sid,
		epoch: ins.epoch, loadAttempt: ins.loadAttempt, taskID: "task-1", seq: 999,
	}
	m.post(ownEvent{kind: evQueryResult, req: staleTaskReq, res: &queryResult{
		req: staleTaskReq, task: ptrTask(mkTask("task-1", changedCron)),
	}})
	// 旧 sessionGeneration 的加载重试。
	m.post(ownEvent{kind: evLoadRetry, shardID: sid, sessionGen: ins.sessionGen - 1, loadAttempt: ins.loadAttempt, epoch: ins.epoch, retryToken: 1})

	// 用一次 inspect 作为事件串行屏障。
	after := m.inspect(sid)
	if after.state != shardOwned || after.epoch != ins.epoch || !after.owned || !after.leadership {
		t.Fatalf("stale results changed state: before=%+v after=%+v", ins, after)
	}
	for _, id := range []string{"bogus-load", "bogus-attempt", "bogus-replay"} {
		if _, ok := s.GetTask(id); ok {
			t.Fatalf("stale result loaded task %s", id)
		}
	}
	if cron, ok := taskCron(s, "task-1"); !ok || cron != testCron {
		t.Fatalf("stale queryTask changed cron to %q", cron)
	}
	waitFor(t, 2*time.Second, "stale campaign results trigger Resign", func() bool {
		return len(cl.resignSnapshot()) >= 2
	})
}

// TestOwnershipLoadingEventBufferAndReplay 覆盖：
// Loading 期间到达的 Add/Change/Delete 事件被缓冲，快照加载后按序回放并做 MySQL 最终校验。
func TestOwnershipLoadingEventBufferAndReplay(t *testing.T) {
	cl := newFakeCluster()
	baseID := "task-base"
	sid := shardIDOf("node-1", []string{"node-1"}, baseID)
	same := idsWithSameShard("node-1", []string{"node-1"}, baseID, 2)
	changedID, addedID := same[0], same[1]
	src := newFakeSource(baseID, changedID)
	loadStarted := make(chan int, 4)
	release := make(chan struct{})
	src.setLoadHook(func(ctx context.Context, call int) ([]define.GetTask, error) {
		select {
		case loadStarted <- call:
		default:
		}
		if call == 1 {
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return src.snapshotTasks()
	})
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	if call := <-loadStarted; call != 1 {
		t.Fatalf("unexpected load call %d", call)
	}
	waitFor(t, 3*time.Second, "target shard loading", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.leadership
	})

	// Loading 期间发生的事件。
	src.setTask(addedID, testCron)
	m.postPubSub(EventData{TaskID: addedID, TE: AddEvent})
	src.setTask(changedID, changedCron)
	m.postPubSub(EventData{TaskID: changedID, TE: ChangeEvent})
	src.deleteTask(baseID)
	m.postPubSub(EventData{TaskID: baseID, TE: DeleteEvent})

	waitFor(t, 2*time.Second, "events buffered while loading", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.pending == 3 && cur.owned == false
	})
	if m.isOwnedShard(baseID) {
		t.Fatalf("shard must not be owned while loading")
	}

	close(release)
	waitFor(t, 5*time.Second, "owned with replayed events", func() bool {
		cur := m.inspect(sid)
		if cur.state != shardOwned || !cur.owned {
			return false
		}
		_, okAdd := s.GetTask(addedID)
		_, okChanged := s.GetTask(changedID)
		_, okDeleted := s.GetTask(baseID)
		cron, _ := taskCron(s, changedID)
		return okAdd && okChanged && !okDeleted && cron == changedCron
	})
	if m.inspect(sid).pending != 0 {
		t.Fatalf("pending should be drained after owned")
	}
}

// TestOwnershipPendingOverflowReload 覆盖：
// Loading 缓冲超过上限时不得静默丢弃或切 Owned，必须使当前加载轮次失效、保留 Leadership、
// 重新查询并最终加载完整快照；持续超限保持 Loading。
func TestOwnershipPendingOverflowReload(t *testing.T) {
	cl := newFakeCluster()
	baseID := "task-base"
	sid := shardIDOf("node-1", []string{"node-1"}, baseID)
	ids := append([]string{baseID}, idsWithSameShard("node-1", []string{"node-1"}, baseID, 5)...)
	src := newFakeSource()
	lane := make(chan int, 8)
	gate1 := make(chan struct{})
	gate2 := make(chan struct{})
	src.setLoadHook(func(ctx context.Context, call int) ([]define.GetTask, error) {
		select {
		case lane <- call:
		default:
		}
		switch call {
		case 1:
			select {
			case <-gate1:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case 2:
			select {
			case <-gate2:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return src.snapshotTasks()
	})
	_, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, func(cfg *ownConfig) {
		cfg.pendingLimit = 2
	})
	if call := <-lane; call != 1 {
		t.Fatalf("unexpected first load call %d", call)
	}
	waitFor(t, 3*time.Second, "target loading before overflow", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.leadership
	})

	publish := func(ids []string) {
		for _, id := range ids {
			src.setTask(id, testCron)
			m.postPubSub(EventData{TaskID: id, TE: AddEvent})
		}
	}
	publish(ids[:3])
	waitFor(t, 3*time.Second, "first overflow invalidates round", func() bool {
		cur := m.inspect(sid)
		// 超限后旧缓冲被清空，触发超限的事件作为新一轮缓冲的第一个事件保留。
		return cur.state == shardLoading && cur.leadership && !cur.owned &&
			cur.pending == 1 && cur.loadAttempt >= 2 && cur.overflowCount >= 1
	})
	if cl.leadershipValue(sid) != "inst-1" {
		t.Fatalf("leadership must be retained on overflow, got %q", cl.leadershipValue(sid))
	}
	if _, ok := m.s.GetTask(ids[0]); ok {
		t.Fatalf("overflow must not apply partial tasks")
	}

	close(gate1)
	if call := <-lane; call != 2 {
		t.Fatalf("expected second load call, got %d", call)
	}
	// 持续超限。
	publish(ids[3:6])
	waitFor(t, 3*time.Second, "second overflow invalidates round", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.leadership && !cur.owned &&
			cur.pending == 2 && cur.loadAttempt >= 3 && cur.overflowCount >= 2
	})
	close(gate2)
	waitFor(t, 5*time.Second, "owned after reload complete", func() bool {
		cur := m.inspect(sid)
		if cur.state != shardOwned || !cur.owned {
			return false
		}
		for _, id := range ids {
			if _, ok := m.s.GetTask(id); !ok {
				return false
			}
		}
		return true
	})
}

// TestOwnershipLoadFailureRetry 覆盖：
// MySQL 加载失败时保留 Leadership，清空半加载资源，定时重试并最终进入 Owned。
func TestOwnershipLoadFailureRetry(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	sid := shardIDOf("node-1", []string{"node-1"}, "task-1")
	called := make(chan int, 4)
	var failFlag int32 = 1
	src.setLoadHook(func(ctx context.Context, call int) ([]define.GetTask, error) {
		select {
		case called <- call:
		default:
		}
		if atomic.LoadInt32(&failFlag) == 1 {
			return nil, errors.New("mysql unavailable")
		}
		return src.snapshotTasks()
	})
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	if call := <-called; call != 1 {
		t.Fatalf("unexpected call %d", call)
	}
	waitFor(t, 3*time.Second, "failure keeps loading and schedules retry", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.leadership && !cur.owned && cur.retryBackoff > 0
	})
	if cl.leadershipValue(sid) != "inst-1" {
		t.Fatalf("leadership should be retained after load failure")
	}
	if _, ok := s.GetTask("task-1"); ok {
		t.Fatalf("failed load must not leave partial tasks")
	}
	atomic.StoreInt32(&failFlag, 0)
	waitFor(t, 4*time.Second, "retry load succeeds", func() bool {
		cur := m.inspect(sid)
		if cur.state != shardOwned || !cur.owned || cur.retryBackoff != 0 {
			return false
		}
		_, ok := s.GetTask("task-1")
		return ok
	})
	if call := <-called; call < 2 {
		t.Fatalf("expected retry load call, got %d", call)
	}
}

// TestOwnershipReplayGetErrorRetries 覆盖：
// 最终校验时 GetTaskByID 返回非 ErrNotExist 错误（如 MySQL 异常）不能被当作任务删除，
// 必须保留 Loading 并进入重试；数据库恢复后任务正常进入 Owned。
func TestOwnershipReplayGetErrorRetries(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	sid := shardIDOf("node-1", []string{"node-1"}, "task-1")
	var fail int32 = 1
	src.setGetHook(func(ctx context.Context, id string) (*define.GetTask, error) {
		if atomic.LoadInt32(&fail) == 1 {
			return nil, errors.New("mysql query failed")
		}
		src.mu.Lock()
		tk, ok := src.tasks[id]
		src.mu.Unlock()
		if !ok {
			return nil, define.ErrNotExist{Value: id}
		}
		cp := tk
		return &cp, nil
	})
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	waitFor(t, 3*time.Second, "get error keeps loading and schedules retry", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.leadership && !cur.owned && cur.retryBackoff > 0
	})
	if _, ok := s.GetTask("task-1"); ok {
		t.Fatalf("replay error must not publish partial task")
	}
	atomic.StoreInt32(&fail, 0)
	waitFor(t, 4*time.Second, "replay retry succeeds", func() bool {
		cur := m.inspect(sid)
		if cur.state != shardOwned || !cur.owned || cur.retryBackoff != 0 {
			return false
		}
		_, ok := s.GetTask("task-1")
		return ok
	})
}

// TestOwnershipLeaderLostDuringLoadingDropsLateLoader 覆盖：
// Loading 期间失去 Leadership，旧 Loader 的迟到结果必须丢弃，新 Leadership 重新加载生效。
func TestOwnershipLeaderLostDuringLoadingDropsLateLoader(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("new-task")
	sid := shardIDOf("node-1", []string{"node-1"}, "new-task")
	oldID := idsWithSameShard("node-1", []string{"node-1"}, "new-task", 1)[0]
	started := make(chan int, 8)
	gate := make(chan struct{})
	src.setLoadHook(func(ctx context.Context, call int) ([]define.GetTask, error) {
		select {
		case started <- call:
		default:
		}
		if call == 1 {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []define.GetTask{mkTask(oldID, testCron)}, nil
		}
		return src.snapshotTasks()
	})
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	if call := <-started; call != 1 {
		t.Fatalf("unexpected call %d", call)
	}
	waitFor(t, 2*time.Second, "loading before revoke", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.leadership && cur.epoch > 0
	})
	oldEpoch := m.inspect(sid).epoch
	oldAttempt := m.inspect(sid).loadAttempt

	// 在 Loading 期间撤销 Leadership。
	cl.revokeLeadership(sid)
	waitFor(t, 5*time.Second, "re-elected and loading new epoch", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardLoading && cur.leadership && cur.epoch > oldEpoch && cur.loadAttempt > oldAttempt
	})
	waitFor(t, 2*time.Second, "lost leadership resigns with deadline", func() bool {
		for _, c := range cl.resignSnapshot() {
			if c.shardID == sid && c.hasDeadline && c.ctxErr == nil {
				return true
			}
		}
		return false
	})

	// 旧 Loader 迟到返回旧 epochs/attempt 数据。
	close(gate)
	waitFor(t, 5*time.Second, "new load owned", func() bool {
		cur := m.inspect(sid)
		if cur.state != shardOwned || !cur.owned {
			return false
		}
		_, okNew := s.GetTask("new-task")
		_, okOld := s.GetTask(oldID)
		return okNew && !okOld
	})
}

// TestOwnershipOldSessionGenerationLoaderIgnored 覆盖：
// Session 失效重连后 sessionGeneration 递增，旧 Generation 的 Loader 迟到结果不得污染新 Session。
func TestOwnershipOldSessionGenerationLoaderIgnored(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("new-task")
	sid := shardIDOf("node-1", []string{"node-1"}, "new-task")
	oldID := idsWithSameShard("node-1", []string{"node-1"}, "new-task", 1)[0]
	started := make(chan int, 16)
	gate := make(chan struct{})
	var gateOnce bool
	src.setLoadHook(func(ctx context.Context, call int) ([]define.GetTask, error) {
		select {
		case started <- call:
		default:
		}
		if call == 1 {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return []define.GetTask{mkTask(oldID, testCron)}, nil
		}
		return src.snapshotTasks()
	})
	_, m, c1 := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	if call := <-started; call != 1 {
		t.Fatalf("unexpected call %d", call)
	}
	_ = gateOnce
	oldGen := m.inspect(sid).sessionGen
	oldEpoch := m.inspect(sid).epoch

	c1.expireSession()
	waitFor(t, 5*time.Second, "reconnected with new generation loading", func() bool {
		cur := m.inspect(sid)
		return cur.sessionGen > oldGen && !cur.paused && cur.state == shardLoading && cur.leadership && cur.epoch > oldEpoch
	})
	close(gate)
	waitFor(t, 8*time.Second, "new generation owned", func() bool {
		cur := m.inspect(sid)
		if cur.sessionGen <= oldGen || cur.state != shardOwned || !cur.owned {
			return false
		}
		_, okNew := m.s.GetTask("new-task")
		_, okOld := m.s.GetTask(oldID)
		return okNew && !okOld
	})
}

// TestOwnershipDynamicMembershipSharding 覆盖：
// 新节点加入成员列表后，一致性哈希重算：旧节点 Resign 不再负责的 Shard，新节点接管其 Shard。
func TestOwnershipDynamicMembershipSharding(t *testing.T) {
	cl := newFakeCluster()
	ids := make([]string, 0, 100)
	for i := 0; i < 100; i++ {
		ids = append(ids, fmt.Sprintf("task-%03d", i))
	}
	src := newFakeSource(ids...)
	s1, m1, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	waitFor(t, 6*time.Second, "node1 owns all tasks", func() bool {
		for _, id := range ids {
			if _, ok := s1.GetTask(id); !ok {
				return false
			}
		}
		return true
	})

	// 新节点注册，node-1 通过 Watch 收到成员变更。
	c2 := cl.newCoordinator()
	if err := c2.Register(context.Background(), cluster.Member{NodeID: "node-2", InstanceID: "inst-2"}); err != nil {
		t.Fatalf("register node-2 failed: %v", err)
	}
	snap, _ := c2.Snapshot(context.Background())
	s2 := newTestSchedule()
	s2.nodeID = "node-2"
	cfg2 := ownConfig{
		nodeID: "node-2", instanceID: "inst-2", shardCount: 256, nodeVirtuals: 100,
		source: src, resignTimeout: 200 * time.Millisecond,
		fenceRepo:    newFakeFenceRepo(),
		coordFactory: func() (cluster.Coordinator, error) { return cl.newCoordinator(), nil },
	}
	m2 := newOwnershipManager(s2, cfg2, c2, snap)
	s2.own = m2
	m2.Start()
	t.Cleanup(func() { s2.Shutdown() })

	waitFor(t, 8*time.Second, "both nodes own disjoint tasks covering all", func() bool {
		c1, c2Count := 0, 0
		for _, id := range ids {
			_, in1 := s1.GetTask(id)
			_, in2 := s2.GetTask(id)
			if in1 && in2 {
				return false
			}
			if !in1 && !in2 {
				return false
			}
			if in1 {
				if !m1.isOwnedShard(id) {
					return false
				}
				c1++
			}
			if in2 {
				if !m2.isOwnedShard(id) {
					return false
				}
				c2Count++
			}
		}
		return c1 > 0 && c2Count > 0
	})
	// node-1 放弃不归属自身的 Shard 时使用独立超时 Context Resign。
	waitFor(t, 3*time.Second, "node1 resigned released shards", func() bool {
		for _, c := range cl.resignSnapshot() {
			if c.hasDeadline && c.ctxErr == nil && c.value == "inst-1" {
				return true
			}
		}
		return false
	})
}

// TestOwnershipSameNodeMultiInstanceTakeover 覆盖：
// 同 nodeID 多 instanceID 注册为独立实例，可同时存在；Leader 失效后等待者接管；旧实例重连后不抢回已由新实例持有的 Shard。
func TestOwnershipSameNodeMultiInstanceTakeover(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-a", "task-b")
	s1, m1, c1 := newOwnNode(t, cl, "node-1", "inst-a", src, nil)
	waitFor(t, 5*time.Second, "inst-a owned", func() bool {
		_, okA := s1.GetTask("task-a")
		_, okB := s1.GetTask("task-b")
		return okA && okB && m1.isOwnedShard("task-a")
	})
	sid := shardIDOf("node-1", []string{"node-1"}, "task-a")

	// 同 nodeID 第二个实例加入；两个实例都期望全部 Shard，通过 Campaign FIFO 排队。
	s2, m2, _ := newOwnNode(t, cl, "node-1", "inst-b", src, nil)
	waitFor(t, 3*time.Second, "inst-b campaigning behind leader", func() bool {
		cur := m2.inspect(sid)
		return cur.state == shardCampaigning && !cur.leadership && cur.desired &&
			cl.hasWaiter(sid, "inst-b")
	})
	if cl.leadershipValue(sid) != "inst-a" {
		t.Fatalf("expected inst-a leader, got %q", cl.leadershipValue(sid))
	}
	// 同一 nodeID 的两个 instanceID 均出现在成员列表中（不互相覆盖）。
	mems := cl.membersSnapshot()
	seen := map[string]bool{}
	for _, m := range mems {
		seen[m.InstanceID] = true
	}
	if !seen["inst-a"] || !seen["inst-b"] {
		t.Fatalf("both instances must be registered, got %+v", mems)
	}

	// inst-a Session 失效：Leadership 释放并提升等待者 inst-b 接管。
	c1.expireSession()
	deadline := time.Now().Add(8 * time.Second)
	for {
		cur := m2.inspect(sid)
		if cur.state == shardOwned && cur.owned {
			_, okA := s2.GetTask("task-a")
			_, okB := s2.GetTask("task-b")
			if okA && okB {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for inst-b takes over shard: m2=%+v m1=%+v leader=%q",
				cur, m1.inspect(sid), cl.leadershipValue(sid))
		}
		time.Sleep(5 * time.Millisecond)
	}
	if cl.leadershipValue(sid) != "inst-b" {
		t.Fatalf("expected inst-b leader after takeover, got %q", cl.leadershipValue(sid))
	}
	waitFor(t, 5*time.Second, "inst-a cleared and paused then reconnected", func() bool {
		cur := m1.inspect(sid)
		_, exists := s1.GetTask("task-a")
		return cur.sessionGen > 1 && !cur.paused && !exists
	})
	// 旧实例重连后重新竞选，但当前 Leader inst-b 仍持有领导权，inst-a 不得抢回。
	waitFor(t, 3*time.Second, "inst-a rejoined as waiter", func() bool {
		cur := m1.inspect(sid)
		return cur.state == shardCampaigning && !cur.leadership && cur.sessionGen > 1
	})
	if cl.leadershipValue(sid) != "inst-b" {
		t.Fatalf("inst-a must not steal leadership from inst-b")
	}
	if m1.isOwnedShard("task-a") {
		t.Fatalf("inst-a must not own shard while inst-b is leader")
	}
}

// TestOwnershipShutdownWithBlockedLoader 覆盖：
// Shutdown 时取消未完成的加载请求，Loader 必须有明确退出路径；之后迟到返回不得修改状态。
func TestOwnershipShutdownWithBlockedLoader(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	started := make(chan int, 4)
	gate := make(chan struct{})
	src.setLoadHook(func(ctx context.Context, call int) ([]define.GetTask, error) {
		select {
		case started <- call:
		default:
		}
		// 故意忽略 ctx，模拟底层 MySQL 驱动迟到返回。
		<-gate
		return src.snapshotTasks()
	})
	s, _, _ := newOwnNode(t, cl, "node-1", "inst-1", src, nil)
	if call := <-started; call != 1 {
		t.Fatalf("unexpected call %d", call)
	}
	done := make(chan struct{})
	go func() {
		s.Shutdown()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("shutdown must not block on stuck loader")
	}
	close(gate)
	time.Sleep(50 * time.Millisecond)
	if _, ok := s.GetTask("task-1"); ok {
		t.Fatalf("late loader result after shutdown must not modify cache")
	}
}

func (c *fakeCluster) membersSnapshot() []cluster.Member {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sortedMembersLocked()
}
