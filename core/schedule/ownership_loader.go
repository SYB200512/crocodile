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

// 本文件实现 ownershipManager 的两个 MySQL 工作协程：
//   loaderLoop —— 按 shard 全量加载任务定义；
//   queryLoop  —— 处理单任务查询与接管回放校验。
// 二者都在独立协程中访问数据库，避免阻塞所有权管理器的单线程事件循环。

// taskSource 抽象任务数据来源：生产环境由 defaultTaskSource（MySQL）实现，
// 测试可注入自定义实现，避免依赖真实数据库。
type taskSource interface {
	LoadAll(ctx context.Context) ([]define.GetTask, error)
	GetByID(ctx context.Context, id string) (*define.GetTask, error)
}

// defaultTaskSource 是基于 MySQL 的默认任务数据源。
type defaultTaskSource struct{}

// LoadAll 拉取全量任务定义（不分页、不过滤）；按 shard 过滤在 runLoadBatch 中完成。
func (defaultTaskSource) LoadAll(ctx context.Context) ([]define.GetTask, error) {
	tasks, _, err := model.GetTasks(ctx, 0, 0, "", "", "")
	return tasks, err
}

// GetByID 按 ID 读取单个任务定义，供任务变更事件与回放校验使用。
func (defaultTaskSource) GetByID(ctx context.Context, id string) (*define.GetTask, error) {
	return model.GetTaskByID(ctx, id)
}

// ---------- Loader 协程 ----------

// loaderLoop 是任务加载协程：从 loadReqCh 取请求，合并后批量查询 MySQL，
// 再把结果以 evLoadResult 事件投递给事件循环。
// 数据库查询不持锁、不直接改状态，因此不会阻塞选主与事件处理。
func (m *ownershipManager) loaderLoop() {
	defer close(m.loaderDone)
	for {
		// 先做一次非阻塞检查，关闭时立即退出。
		select {
		//如果加载上下文已取消，直接返回
		case <-m.loaderCtx.Done():
			return
		default:
		}
		// 等待下一个加载请求或上下文取消。
		select {
		case <-m.loaderCtx.Done():
			return
		// 从 loadReqCh 取下一个加载请求
		case req := <-m.loadReqCh:
			batch := []loadRequest{req}
			// 尽量把已排队的请求合并成一批（上限 64），
			// 让一次 LoadAll 服务多个 shard，降低数据库压力。
		drain:
			for len(batch) < 64 {
				select {
				case r := <-m.loadReqCh:
					batch = append(batch, r)
				default:
					break drain
				}
			}
			//执行加载请求，合并所有 shard 的任务定义
			res := m.runLoadBatch(batch)
			if m.isClosing() {
				// 会话已关闭：结果作废，不再投递事件。
				continue
			}
			// 结果统一回到事件循环串行处理（校验归属与 epoch 后再落地任务）。
			m.post(ownEvent{kind: evLoadResult, batch: res})
		}
	}
}

// runLoadBatch 执行一批加载请求：只调用一次 LoadAll 取得全量任务，
// 再按各请求携带的 sharder 把任务划分到对应 shard。
// 返回结果保留原始请求，供事件循环逐个校验 sessionGen/epoch/loadAttempt。
func (m *ownershipManager) runLoadBatch(batch []loadRequest) *loadResult {
	// 同一批次来自同一会话代次，任取一个作为结果标记即可。
	gen := batch[0].sessionGen
	// 数据库查询受 loadTimeout 限制：超时即视为整批失败，由事件循环安排重试。
	ctx, cancel := context.WithTimeout(m.loaderCtx, m.cfg.loadTimeout)
	defer cancel()
	// 定义查询结果结构体，包含任务列表和错误信息。
	type qres struct {
		tasks []define.GetTask
		err   error
	}
	// 查询放在独立 goroutine：即使驱动不响应 ctx，本函数也能在超时后立即返回；
	// channel 留 1 个缓冲，保证查询结束时该 goroutine 不会永久阻塞。
	ch := make(chan qres, 1)
	go func() {
		tasks, err := m.cfg.source.LoadAll(ctx)
		ch <- qres{tasks: tasks, err: err}
	}()
	select {
	case <-ctx.Done():
		// 超时：携带原始请求返回错误，事件循环按 shard 退避重试。
		return &loadResult{requests: batch, sessionGen: gen, err: ctx.Err()}
	case r := <-ch:
		if r.err != nil {
			// 查询失败：整批失败，保留领导权并退避重试。
			return &loadResult{requests: batch, sessionGen: gen, err: r.err}
		}
		// 按 (shardID, loadAttempt) 分组：同一批里同一 shard 可能因重试存在多个 attempt 请求。
		grouped := make(map[loadKey][]define.GetTask)
		//外循环：遍历每个请求，查询这个请求对应的任务
		for _, req := range batch {
			if req.sharder == nil {
				// 没有分片器快照的请求直接跳过（防御性处理，正常流程不会出现）。
				continue
			}
			key := loadKey{shardID: req.shardID, loadAttempt: req.loadAttempt}
			for _, tk := range r.tasks {
				// 只保留确实属于该 shard 的任务，避免把其他 shard 的任务加载进来。
				if req.sharder.ShardOf(tk.ID) == req.shardID {
					grouped[key] = append(grouped[key], tk)
				}
			}
		}
		// 返回加载结果，包含原始请求、分组后任务列表、会话代次。
		return &loadResult{requests: batch, grouped: grouped, sessionGen: gen}
	}
}

// submitLoadLocked 非阻塞地提交一次加载请求；通道已满时改为退避重试。
// 调用方必须处于事件循环内，即持有该 shard 的本地状态。
func (m *ownershipManager) submitLoadLocked(st *shardLocalState) {
	// 请求携带 epoch/attempt/sessionGen 与 sharder 快照，
	// 供结果返回时做有效性校验与分片归属判断。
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

// handleLoadResultLocked 在事件循环内处理加载结果：
// 只有 sessionGen、epoch、loadAttempt 与当前状态全部匹配的请求才会落地任务，
// 迟到结果与已失权结果一律丢弃。
func (m *ownershipManager) handleLoadResultLocked(ev ownEvent) {
	res := ev.batch
	if res == nil || m.closing {
		// 关闭中或结果为空：忽略。
		return
	}
	for _, req := range res.requests {
		if req.sessionGen != m.sessionGen {
			// 跨会话的迟到结果：丢弃。
			continue
		}
		st := m.shards[req.shardID]
		if st == nil || !st.leadership || st.state != shardLoading ||
			st.loadAttempt != req.loadAttempt || st.epoch != req.epoch {
			// 迟到结果 / 已换 attempt / 已失权：丢弃，不影响当前状态。
			continue
		}
		if res.err != nil {
			// 加载失败：不清除领导权，而是清空本轮状态后退避重试，避免 shard 长时间无主。
			log.Error("load shard tasks failed, keep leadership and retry",
				zap.Int("shard", req.shardID), zap.Error(res.err))
			m.clearShardTasksLocked(st)
			st.snapshotTasks = nil
			st.stage = stageNone
			m.scheduleLoadRetryLocked(st)
			continue
		}
		// 取出本 shard、本 attempt 的任务集合。
		tasks := res.grouped[loadKey{shardID: req.shardID, loadAttempt: req.loadAttempt}]
		if !st.activatedAt.IsZero() {
			// 观测从 fence 激活到任务加载完成（进入回放前）的耗时。
			metrics.ShardRecoveryDuration.Observe(time.Since(st.activatedAt).Seconds())
		}
		// 先乐观落地任务，再交给 query worker 做回放与最终一致性校验。
		m.startReplayLocked(st, tasks)
	}
}

// scheduleLoadRetryLocked 安排一次加载重试：指数退避，1s 起步、上限 30s。
// retryToken 用于让旧的定时器回调失效，避免重复触发重试。
func (m *ownershipManager) scheduleLoadRetryLocked(st *shardLocalState) {
	// 自增令牌并随定时器捕获；回调触发时若令牌已变化则直接忽略。
	st.retryToken++
	token := st.retryToken
	backoff := st.retryBackoff
	if backoff <= 0 {
		backoff = time.Second
	} else {
		// 退避时间翻倍，上限 30s。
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
		// 定时器到点后投递事件，真正的重试在事件循环里执行，避免并发修改状态。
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

// handleLoadRetryLocked 处理退避到期后的重试：校验令牌后递增 loadAttempt，
// 使仍在途的旧加载结果失效，再重新提交加载。
func (m *ownershipManager) handleLoadRetryLocked(ev ownEvent) {
	// 会话不一致或已关闭：忽略。
	if m.closing || ev.sessionGen != m.sessionGen {
		return
	}
	st := m.shards[ev.shardID]
	if st == nil || !st.leadership || st.state != shardLoading {
		return
	}
	// 令牌/attempt/epoch 任一不匹配，说明是过期定时器：忽略。
	if ev.retryToken != st.retryToken || ev.loadAttempt != st.loadAttempt || ev.epoch != st.epoch {
		return
	}
	st.retryTimer = nil
	// attempt 递增会使此前在途的加载/查询结果在结果处理时被丢弃。
	st.loadAttempt++
	m.clearShardTasksLocked(st)
	st.snapshotTasks = nil
	st.stage = stageNone
	m.submitLoadLocked(st)
}

// startReplayLocked 在 Ownership Manager 协程内暂存快照任务，并将回放/最终校验交给 query worker。
// 快照任务先乐观 addtask，随后由 query worker 叠加 Loading 期间缓冲的事件并回查 MySQL，
// 得到最终任务集后再整体校正，保证接管结果与数据库一致。
func (m *ownershipManager) startReplayLocked(st *shardLocalState, tasks []define.GetTask) {
	// 重新接管时先清空该 shard 之前的本地任务，避免残留。
	m.clearShardTasksLocked(st)
	// 按任务 ID 去重，形成回放基线。
	snapTasks := make(map[string]define.GetTask, len(tasks))
	for i := range tasks {
		tk := tasks[i]
		if _, exists := snapTasks[tk.ID]; exists {
			continue
		}
		snapTasks[tk.ID] = tk
		tcp := tk
		// 乐观应用：先让调度器按快照开始工作。
		m.applyTaskLocked(st, &tcp)
	}
	st.snapshotTasks = snapTasks
	st.stage = stageReplay
	// 拷贝并清空缓冲事件：避免 query worker 与事件循环并发读写同一个切片。
	events := make([]EventData, len(st.pending))
	copy(events, st.pending)
	st.pending = nil
	// 交给 query worker 做回放与最终校验。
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

// submitQueryLocked 提交一次查询请求；通道满时阻塞等待，直到查询协程取走或查询上下文结束。
func (m *ownershipManager) submitQueryLocked(req queryRequest) {
	select {
	case m.queryReqCh <- req:
	case <-m.queryCtx.Done():
	}
}

// ---------- Query worker（MySQL 查询全部在独立协程执行，结果经事件通道返回） ----------

// queryLoop 是查询协程：串行执行 queryTask / queryReplay 两类 MySQL 查询，
// 结果以 evQueryResult 事件回到事件循环，所有状态变更仍只发生在事件循环内。
func (m *ownershipManager) queryLoop() {
	// 查询协程结束时，关闭查询完成通道
	defer close(m.queryDone)
	for {
		// 先做一次非阻塞检查，关闭时立即退出。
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
				// 关闭中：结果不再投递。
				continue
			}
			m.post(ownEvent{kind: evQueryResult, req: req, res: res})
		}
	}
}

// runQuery 执行查询请求，分两类：
//
//	queryTask  ：按 ID 读取单个任务（任务 Add/Change 事件落地用）；
//	queryReplay：以加载快照为基线，叠加 Loading 期间缓冲的事件，
//	             再逐个回查 MySQL 做最终校验，得出接管后应有的任务集合，
//	             并分离出需要补做的 Run/Kill 操作。
func (m *ownershipManager) runQuery(req queryRequest) *queryResult {
	//先建立查询结果结构体，将原始请求封装到结果中
	res := &queryResult{req: req}
	ctx, cancel := context.WithTimeout(m.queryCtx, m.cfg.queryTimeout)
	defer cancel()
	// get 区分「任务不存在」与「查询失败」：前者是正常语义，后者必须上抛以触发重试。
	get := func(id string) (*define.GetTask, bool, error) {
		t, err := m.cfg.source.GetByID(ctx, id)
		if err != nil {
			// model.GetTaskByID 在任务不存在时返回 define.ErrNotExist{Value:id}；
			// 仅将该错误视为 notFound，数据库/上下文等其他错误必须向上返回以触发重试。
			var notExist define.ErrNotExist
			if errors.As(err, &notExist) { //任务不存在=正常业务语义
				return nil, true, nil
			}
			return nil, false, err //数据库/超时等错误=必须上抛
		}
		return t, false, nil
	}
	switch req.kind {
	case queryTask:
		// 单个任务：返回读取结果，由事件循环结合 seq 判断是否仍然有效。
		t, nf, err := get(req.taskID)
		res.task, res.notFound, res.err = t, nf, err
	case queryReplay:
		final := make(map[string]define.GetTask, len(req.snapshotTasks))
		ids := make(map[string]struct{}, len(req.snapshotTasks)+len(req.events))
		for id, t := range req.snapshotTasks {
			final[id] = t        //以快照为基线
			ids[id] = struct{}{} //收集所有需要回查最新状态的 ID（快照 + 事件涉及）
		}
		// 叠加 Loading 期间缓冲的事件；Run/Kill 不改变任务集合，单独收集待接管后补做。
		var ops []EventData //需要补做的 Run/Kill 操作
		for _, ev := range req.events {
			switch ev.TE {
			case AddEvent, ChangeEvent:
				//先登记任务 ID，后续回查时会更新最新状态
				ids[ev.TaskID] = struct{}{}
				//根据事件类型，更新或删除任务状态，t:任务最新状态，nf:任务不存在
				t, nf, err := get(ev.TaskID)
				if err != nil {
					res.err = err
					return res
				}
				if nf {
					//任务不存在=正常业务语义，直接删除快照中的任务
					delete(final, ev.TaskID)
				} else if t != nil {
					//任务存在=正常业务语义，更新快照中的任务状态
					final[ev.TaskID] = *t
				}
			case DeleteEvent:
				ids[ev.TaskID] = struct{}{}
				delete(final, ev.TaskID)
			case RunEvent, KillEvent:
				//Run/Kill 事件：直接收集到操作列表
				ops = append(ops, ev)
			}
		}
		// 最终状态校验：以 MySQL 最新定义为准，覆盖快照与事件叠加带来的偏差。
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

// handleQueryResultLocked 在事件循环内应用查询结果：
//
//	queryTask  ：校验 seq 后增量更新单个任务；
//	queryReplay：校验状态后整体替换该 shard 的任务集合并进入 Owned，
//	             再补做 Run/Kill，最后按序处理 Loading 期间缓冲的事件。
func (m *ownershipManager) handleQueryResultLocked(ev ownEvent) {
	if m.closing || ev.res == nil {
		// 关闭中或结果为空：忽略。
		return
	}
	req := ev.req
	if req.sessionGen != m.sessionGen {
		// 跨会话的迟到结果：丢弃。
		return
	}
	st := m.shards[req.shardID]
	if st == nil || st.epoch != req.epoch || !st.leadership {
		// shard 已失权或 epoch 已变化：丢弃。
		return
	}
	res := ev.res
	switch req.kind {
	case queryTask:
		// 只有仍处于 Owned 且加载轮次未变的 shard 才能增量应用结果。
		if st.state != shardOwned || st.loadAttempt != req.loadAttempt {
			return
		}
		// seq 不匹配说明期间又有新事件，旧结果作废，避免用旧数据覆盖新状态。
		if seq, ok := st.taskSeq[req.taskID]; !ok || seq != req.seq {
			return
		}
		if res.err != nil {
			// 查询失败：保留现有任务，等下一次事件或重放修正。
			log.Error("get task for event failed", zap.String("taskid", req.taskID), zap.Error(res.err))
			return
		}
		if res.notFound || res.task == nil {
			// 任务已被删除：同步从调度器和本地集合中移除。
			m.s.deletetask(req.taskID)
			delete(st.tasks, req.taskID)
			return
		}
		// 应用最新定义（内部会覆盖同 ID 的旧任务）。
		m.applyTaskLocked(st, res.task)
	case queryReplay:
		// 只处理仍处于本次加载 Replay 阶段的结果，其余视为迟到结果。
		if st.state != shardLoading || st.loadAttempt != req.loadAttempt || st.stage != stageReplay {
			return
		}
		if res.err != nil {
			// 回放失败：保留领导权，清空本轮状态后退避重试。
			log.Error("replay/verify shard tasks failed, keep leadership and retry",
				zap.Int("shard", req.shardID), zap.Error(res.err))
			m.clearShardTasksLocked(st)
			st.snapshotTasks = nil
			st.stage = stageNone
			m.scheduleLoadRetryLocked(st)
			return
		}
		// 最终校验通过：清空乐观应用的任务，按最终集合重新落地，确保与 MySQL 一致。
		m.clearShardTasksLocked(st)
		for _, tk := range res.finalTasks {
			tcp := tk
			m.applyTaskLocked(st, &tcp)
		}
		// 补做 Loading 期间被缓冲的 Run/Kill 操作。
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
		// 清理重试相关状态，进入稳定 Owned。
		st.snapshotTasks = nil
		st.stage = stageNone
		st.retryBackoff = 0
		st.retryToken++
		if st.retryTimer != nil {
			st.retryTimer.Stop()
			st.retryTimer = nil
		}
		st.state = shardOwned
		// 对外标记该 shard 已归属当前节点（isOwnedShard 随即返回 true）。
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

// handlePubSubLocked 处理 Redis 任务事件（Add/Change/Delete/Run/Kill）：
// 先定位任务所属 shard，再按该 shard 的本地状态分流；全部在事件循环单协程内执行。
func (m *ownershipManager) handlePubSubLocked(data EventData) {
	if m.closing || m.paused {
		return
	}
	shID, ok := m.shardOfTask(data.TaskID)
	if !ok {
		// 任务无法映射到 shard（如分片器未就绪）：忽略。
		return
	}
	st := m.shards[shID]
	if st == nil {
		// 本节点没有该 shard 的本地状态：忽略。
		return
	}
	switch st.state {
	case shardOwned:
		// 已接管：立即按事件类型处理。
		m.dispatchOwnedEventLocked(st, data)
	case shardLoading:
		// 接管中：先缓冲事件，待回放完成后按序补做；缓冲区超限则整体重载。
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

// handlePendingOverflowLocked 处理 Loading 阶段事件缓冲溢出：
// 丢弃本轮缓冲与乐观任务，递增 loadAttempt 使在途结果失效，立即重新全量加载；
// 领导权保留，状态继续保持 Loading。
func (m *ownershipManager) handlePendingOverflowLocked(st *shardLocalState) {
	st.overflowCount++
	log.Error("pending task events overflow, invalidate current load round and reload",
		zap.Int("shard", st.shardID), zap.Int("count", st.overflowCount), zap.Int("limit", m.pendingLimit()))
	// attempt 递增让本轮在途的 load/query 结果全部失效。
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

// dispatchOwnedEventLocked 在 Owned 状态下处理单个事件：
//
//	Add/Change：记录事件序号后异步查询最新定义，结果返回时用 seq 判断是否仍有效；
//	Delete    ：直接删除本地任务并递增序号；
//	Run/Kill  ：立即触发执行/终止，不访问数据库。
func (m *ownershipManager) dispatchOwnedEventLocked(st *shardLocalState, data EventData) {
	switch data.TE {
	case AddEvent, ChangeEvent:
		// 递增事件序号并记录该任务的最新序号，用于丢弃乱序返回的旧查询结果。
		st.eventSeq++
		seq := st.eventSeq
		st.taskSeq[data.TaskID] = seq
		// 异步查询最新定义，结果经 evQueryResult 回到事件循环应用。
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
		// 删除立即生效，同时递增序号使在途的旧查询结果失效。
		st.eventSeq++
		st.taskSeq[data.TaskID] = st.eventSeq
		m.s.deletetask(data.TaskID)
		delete(st.tasks, data.TaskID)
	case RunEvent:
		// 手动运行：异步执行，避免阻塞事件循环。
		task, ok := m.s.GetTask(data.TaskID)
		if !ok {
			log.Error("Can not get Task", zap.String("taskid", data.TaskID))
			return
		}
		tt := task
		go tt.StartRun(define.Manual)
	case KillEvent:
		// 终止任务：取消其运行上下文。
		m.s.killtask(data.TaskID)
	default:
		log.Warn("unsupport task event", zap.Any("data", data))
	}
}
