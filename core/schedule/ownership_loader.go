package schedule

import (
	"context"
	"errors"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/metrics"
	"github.com/labulaka521/crocodile/core/model"
	"github.com/labulaka521/crocodile/core/utils/define"
	"go.uber.org/zap"
)

type taskSource interface {
	LoadAll(ctx context.Context) ([]define.GetTask, error)
	GetByID(ctx context.Context, id string) (*define.GetTask, error)
}

type defaultTaskSource struct{}

func (defaultTaskSource) LoadAll(ctx context.Context) ([]define.GetTask, error) {
	tasks, _, err := model.GetTasks(ctx, 0, 0, "", "", "")
	return tasks, err
}

func (defaultTaskSource) GetByID(ctx context.Context, id string) (*define.GetTask, error) {
	return model.GetTaskByID(ctx, id)
}

// ---------- Loader 协程 ----------

func (m *ownershipManager) loaderLoop() {
	defer close(m.loaderDone)
	for {
		select {
		case <-m.loaderCtx.Done():
			return
		default:
		}
		select {
		case <-m.loaderCtx.Done():
			return
		case req := <-m.loadReqCh:
			batch := []loadRequest{req}
		drain:
			for len(batch) < 64 {
				select {
				case r := <-m.loadReqCh:
					batch = append(batch, r)
				default:
					break drain
				}
			}
			res := m.runLoadBatch(batch)
			if m.isClosing() {
				continue
			}
			m.post(ownEvent{kind: evLoadResult, batch: res})
		}
	}
}

func (m *ownershipManager) runLoadBatch(batch []loadRequest) *loadResult {
	gen := batch[0].sessionGen
	ctx, cancel := context.WithTimeout(m.loaderCtx, m.cfg.loadTimeout)
	defer cancel()
	type qres struct {
		tasks []define.GetTask
		err   error
	}
	ch := make(chan qres, 1)
	go func() {
		tasks, err := m.cfg.source.LoadAll(ctx)
		ch <- qres{tasks: tasks, err: err}
	}()
	select {
	case <-ctx.Done():
		return &loadResult{requests: batch, sessionGen: gen, err: ctx.Err()}
	case r := <-ch:
		if r.err != nil {
			return &loadResult{requests: batch, sessionGen: gen, err: r.err}
		}
		grouped := make(map[loadKey][]define.GetTask)
		for _, req := range batch {
			if req.sharder == nil {
				continue
			}
			key := loadKey{shardID: req.shardID, loadAttempt: req.loadAttempt}
			for _, tk := range r.tasks {
				if req.sharder.ShardOf(tk.ID) == req.shardID {
					grouped[key] = append(grouped[key], tk)
				}
			}
		}
		return &loadResult{requests: batch, grouped: grouped, sessionGen: gen}
	}
}

func (m *ownershipManager) submitLoadLocked(st *shardLocalState) {
	req := loadRequest{
		shardID:     st.shardID,
		loadAttempt: st.loadAttempt,
		sessionGen:  m.sessionGen,
		epoch:       st.epoch,
		sharder:     m.currentSharderSnapshot(),
	}
	select {
	case m.loadReqCh <- req:
	default:
		// 请求通道暂时已满，稍后重试，不阻塞 Ownership Manager。
		m.scheduleLoadRetryLocked(st)
	}
}

func (m *ownershipManager) handleLoadResultLocked(ev ownEvent) {
	res := ev.batch
	if res == nil || m.closing {
		return
	}
	for _, req := range res.requests {
		if req.sessionGen != m.sessionGen {
			continue
		}
		st := m.shards[req.shardID]
		if st == nil || !st.leadership || st.state != shardLoading ||
			st.loadAttempt != req.loadAttempt || st.epoch != req.epoch {
			// 迟到结果 / 已换 attempt / 已失权：丢弃，不影响当前状态。
			continue
		}
		if res.err != nil {
			log.Error("load shard tasks failed, keep leadership and retry",
				zap.Int("shard", req.shardID), zap.Error(res.err))
			m.clearShardTasksLocked(st)
			st.snapshotTasks = nil
			st.stage = stageNone
			m.scheduleLoadRetryLocked(st)
			continue
		}
		tasks := res.grouped[loadKey{shardID: req.shardID, loadAttempt: req.loadAttempt}]
		if !st.activatedAt.IsZero() {
			metrics.ShardRecoveryDuration.Observe(time.Since(st.activatedAt).Seconds())
		}
		m.startReplayLocked(st, tasks)
	}
}

func (m *ownershipManager) scheduleLoadRetryLocked(st *shardLocalState) {
	st.retryToken++
	token := st.retryToken
	backoff := st.retryBackoff
	if backoff <= 0 {
		backoff = time.Second
	} else {
		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
	st.retryBackoff = backoff
	if st.retryTimer != nil {
		st.retryTimer.Stop()
	}
	gen, attempt, epoch := m.sessionGen, st.loadAttempt, st.epoch
	shardID := st.shardID
	st.retryTimer = time.AfterFunc(backoff, func() {
		if m.isClosing() {
			return
		}
		m.post(ownEvent{
			kind:        evLoadRetry,
			shardID:     shardID,
			sessionGen:  gen,
			loadAttempt: attempt,
			epoch:       epoch,
			retryToken:  token,
		})
	})
}

func (m *ownershipManager) handleLoadRetryLocked(ev ownEvent) {
	if m.closing || ev.sessionGen != m.sessionGen {
		return
	}
	st := m.shards[ev.shardID]
	if st == nil || !st.leadership || st.state != shardLoading {
		return
	}
	if ev.retryToken != st.retryToken || ev.loadAttempt != st.loadAttempt || ev.epoch != st.epoch {
		return
	}
	st.retryTimer = nil
	st.loadAttempt++
	m.clearShardTasksLocked(st)
	st.snapshotTasks = nil
	st.stage = stageNone
	m.submitLoadLocked(st)
}

// startReplayLocked 在 Ownership Manager 协程内暂存快照任务，并将回放/最终校验交给 query worker。
func (m *ownershipManager) startReplayLocked(st *shardLocalState, tasks []define.GetTask) {
	m.clearShardTasksLocked(st)
	snapTasks := make(map[string]define.GetTask, len(tasks))
	for i := range tasks {
		tk := tasks[i]
		if _, exists := snapTasks[tk.ID]; exists {
			continue
		}
		snapTasks[tk.ID] = tk
		tcp := tk
		m.applyTaskLocked(st, &tcp)
	}
	st.snapshotTasks = snapTasks
	st.stage = stageReplay
	events := make([]EventData, len(st.pending))
	copy(events, st.pending)
	st.pending = nil
	req := queryRequest{
		kind:          queryReplay,
		sessionGen:    m.sessionGen,
		shardID:       st.shardID,
		epoch:         st.epoch,
		loadAttempt:   st.loadAttempt,
		events:        events,
		snapshotTasks: snapTasks,
	}
	m.submitQueryLocked(req)
}

func (m *ownershipManager) submitQueryLocked(req queryRequest) {
	select {
	case m.queryReqCh <- req:
	case <-m.queryCtx.Done():
	}
}

// ---------- Query worker（MySQL 查询全部在独立协程执行，结果经事件通道返回） ----------

func (m *ownershipManager) queryLoop() {
	defer close(m.queryDone)
	for {
		select {
		case <-m.queryCtx.Done():
			return
		default:
		}
		select {
		case <-m.queryCtx.Done():
			return
		case req := <-m.queryReqCh:
			res := m.runQuery(req)
			if m.isClosing() {
				continue
			}
			m.post(ownEvent{kind: evQueryResult, req: req, res: res})
		}
	}
}

func (m *ownershipManager) runQuery(req queryRequest) *queryResult {
	res := &queryResult{req: req}
	ctx, cancel := context.WithTimeout(m.queryCtx, m.cfg.queryTimeout)
	defer cancel()
	get := func(id string) (*define.GetTask, bool, error) {
		t, err := m.cfg.source.GetByID(ctx, id)
		if err != nil {
			// model.GetTaskByID 在任务不存在时返回 define.ErrNotExist{Value:id}；
			// 仅将该错误视为 notFound，数据库/上下文等其他错误必须向上返回以触发重试。
			var notExist define.ErrNotExist
			if errors.As(err, &notExist) {
				return nil, true, nil
			}
			return nil, false, err
		}
		return t, false, nil
	}
	switch req.kind {
	case queryTask:
		t, nf, err := get(req.taskID)
		res.task, res.notFound, res.err = t, nf, err
	case queryReplay:
		final := make(map[string]define.GetTask, len(req.snapshotTasks))
		ids := make(map[string]struct{}, len(req.snapshotTasks)+len(req.events))
		for id, t := range req.snapshotTasks {
			final[id] = t
			ids[id] = struct{}{}
		}
		var ops []EventData
		for _, ev := range req.events {
			switch ev.TE {
			case AddEvent, ChangeEvent:
				ids[ev.TaskID] = struct{}{}
				t, nf, err := get(ev.TaskID)
				if err != nil {
					res.err = err
					return res
				}
				if nf {
					delete(final, ev.TaskID)
				} else if t != nil {
					final[ev.TaskID] = *t
				}
			case DeleteEvent:
				ids[ev.TaskID] = struct{}{}
				delete(final, ev.TaskID)
			case RunEvent, KillEvent:
				ops = append(ops, ev)
			}
		}
		// 最终状态校验：以 MySQL 最新定义为准。
		for id := range ids {
			t, nf, err := get(id)
			if err != nil {
				res.err = err
				return res
			}
			if nf {
				delete(final, id)
			} else if t != nil {
				final[id] = *t
			}
		}
		res.finalTasks = final
		res.runOps = ops
	}
	return res
}

func (m *ownershipManager) handleQueryResultLocked(ev ownEvent) {
	if m.closing || ev.res == nil {
		return
	}
	req := ev.req
	if req.sessionGen != m.sessionGen {
		return
	}
	st := m.shards[req.shardID]
	if st == nil || st.epoch != req.epoch || !st.leadership {
		return
	}
	res := ev.res
	switch req.kind {
	case queryTask:
		if st.state != shardOwned || st.loadAttempt != req.loadAttempt {
			return
		}
		if seq, ok := st.taskSeq[req.taskID]; !ok || seq != req.seq {
			return
		}
		if res.err != nil {
			log.Error("get task for event failed", zap.String("taskid", req.taskID), zap.Error(res.err))
			return
		}
		if res.notFound || res.task == nil {
			m.s.deletetask(req.taskID)
			delete(st.tasks, req.taskID)
			return
		}
		m.applyTaskLocked(st, res.task)
	case queryReplay:
		if st.state != shardLoading || st.loadAttempt != req.loadAttempt || st.stage != stageReplay {
			return
		}
		if res.err != nil {
			log.Error("replay/verify shard tasks failed, keep leadership and retry",
				zap.Int("shard", req.shardID), zap.Error(res.err))
			m.clearShardTasksLocked(st)
			st.snapshotTasks = nil
			st.stage = stageNone
			m.scheduleLoadRetryLocked(st)
			return
		}
		m.clearShardTasksLocked(st)
		for _, tk := range res.finalTasks {
			tcp := tk
			m.applyTaskLocked(st, &tcp)
		}
		for _, op := range res.runOps {
			switch op.TE {
			case RunEvent:
				if task, ok := m.s.GetTask(op.TaskID); ok {
					tt := task
					go tt.StartRun(define.Manual)
				}
			case KillEvent:
				m.s.killtask(op.TaskID)
			}
		}
		st.snapshotTasks = nil
		st.stage = stageNone
		st.retryBackoff = 0
		st.retryToken++
		if st.retryTimer != nil {
			st.retryTimer.Stop()
			st.retryTimer = nil
		}
		st.state = shardOwned
		m.setOwned(st.shardID, true)
		// 回放期间新到达并缓冲的事件在切到 Owned 后按序处理（同一事件循环内，无并发插入）。
		pending := st.pending
		st.pending = nil
		for _, d := range pending {
			m.dispatchOwnedEventLocked(st, d)
		}
	}
}

// ---------- Redis Pub/Sub 事件（仅在 Ownership Manager 单协程内处理） ----------

func (m *ownershipManager) handlePubSubLocked(data EventData) {
	if m.closing || m.paused {
		return
	}
	shID, ok := m.shardOfTask(data.TaskID)
	if !ok {
		return
	}
	st := m.shards[shID]
	if st == nil {
		return
	}
	switch st.state {
	case shardOwned:
		m.dispatchOwnedEventLocked(st, data)
	case shardLoading:
		if len(st.pending) >= m.pendingLimit() {
			m.handlePendingOverflowLocked(st)
		}
		if st.state == shardLoading {
			st.pending = append(st.pending, data)
		}
	default:
		// Unowned / Campaigning / Releasing：忽略，接管后会按 MySQL 最新快照加载。
	}
}

func (m *ownershipManager) handlePendingOverflowLocked(st *shardLocalState) {
	st.overflowCount++
	log.Error("pending task events overflow, invalidate current load round and reload",
		zap.Int("shard", st.shardID), zap.Int("count", st.overflowCount), zap.Int("limit", m.pendingLimit()))
	st.loadAttempt++
	if st.retryTimer != nil {
		st.retryTimer.Stop()
		st.retryTimer = nil
	}
	st.retryToken++
	m.clearShardTasksLocked(st)
	st.snapshotTasks = nil
	st.stage = stageNone
	st.pending = nil
	st.retryBackoff = 0
	// 保留 Leadership，状态保持 Loading，立即重新查询 MySQL。
	m.submitLoadLocked(st)
}

func (m *ownershipManager) dispatchOwnedEventLocked(st *shardLocalState, data EventData) {
	switch data.TE {
	case AddEvent, ChangeEvent:
		st.eventSeq++
		seq := st.eventSeq
		st.taskSeq[data.TaskID] = seq
		m.submitQueryLocked(queryRequest{
			kind:        queryTask,
			sessionGen:  m.sessionGen,
			shardID:     st.shardID,
			epoch:       st.epoch,
			loadAttempt: st.loadAttempt,
			taskID:      data.TaskID,
			seq:         seq,
		})
	case DeleteEvent:
		st.eventSeq++
		st.taskSeq[data.TaskID] = st.eventSeq
		m.s.deletetask(data.TaskID)
		delete(st.tasks, data.TaskID)
	case RunEvent:
		task, ok := m.s.GetTask(data.TaskID)
		if !ok {
			log.Error("Can not get Task", zap.String("taskid", data.TaskID))
			return
		}
		tt := task
		go tt.StartRun(define.Manual)
	case KillEvent:
		m.s.killtask(data.TaskID)
	default:
		log.Warn("unsupport task event", zap.Any("data", data))
	}
}
