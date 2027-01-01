package schedule

import (
	"context"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/metrics"
	"github.com/labulaka521/crocodile/core/schedule/cluster"
	"github.com/labulaka521/crocodile/core/schedule/shard"
	"go.uber.org/zap"
)

func (m *ownershipManager) startWatchLocked(coord cluster.Coordinator, snap cluster.MemberSnapshot, gen uint64) {
	if m.watchCancel != nil {
		m.watchCancel()
		m.watchCancel = nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.watchCancel = cancel
	ch, err := coord.Watch(ctx, snap.Revision)
	if err != nil {
		log.Error("watch members failed", zap.Error(err))
		return
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case u, ok := <-ch:
				if !ok {
					return
				}
				m.post(ownEvent{kind: evMembers, snap: u.Snapshot, reset: u.Reset, sessionGen: gen})
			}
		}
	}()
}

func (m *ownershipManager) startSessionWatchLocked(coord cluster.Coordinator, gen uint64) {
	go func() {
		select {
		case <-coord.SessionDone():
			m.post(ownEvent{kind: evSessionLost, sessionGen: gen})
		case <-m.stopCh:
		}
	}()
}

func (m *ownershipManager) applyMembersLocked(snap cluster.MemberSnapshot) {
	if m.closing || m.paused {
		return
	}
	nodes := sortedNodeIDs(snap)
	if len(nodes) == 0 {
		return
	}
	sh, err := shard.NewSharder(shard.Config{
		NodeID:       m.cfg.nodeID,
		Nodes:        nodes,
		ShardCount:   m.cfg.shardCount,
		NodeVirtuals: m.cfg.nodeVirtuals,
	})
	if err != nil {
		// 成员快照可能短暂不含自己（例如注册尚未可见），等待下一次更新。
		log.Warn("rebuild sharder failed", zap.Error(err), zap.Strings("nodes", nodes))
		return
	}
	m.sharder = sh
	m.setSharder(sh)
	m.reconcileLocked()
}

func (m *ownershipManager) reconcileLocked() {
	if m.closing || m.paused || m.pausedFlag {
		return
	}
	if m.sharder == nil {
		return
	}
	desired := make(map[int]bool)
	for _, id := range m.sharder.OwnedShards() {
		desired[id] = true
	}
	for id, want := range desired {
		st := m.ensureShardLocked(id)
		st.desired = want
	}
	for id, st := range m.shards {
		want := desired[id]
		st.desired = want
		if want {
			if st.state == shardUnowned && !st.leadership {
				m.startCampaignLocked(id)
			}
			continue
		}
		if st.state != shardUnowned || st.leadership {
			wasLeader := st.leadership || st.state == shardActivating || st.state == shardLoading || st.state == shardOwned
			st.campaignAttempt++
			el := m.releaseShardLocked(id)
			if wasLeader && el != nil {
				m.startResign(el)
			}
		}
	}
}

func (m *ownershipManager) scheduleResyncLocked(delay time.Duration) {
	if m.closing {
		return
	}
	if delay <= 0 {
		delay = 50 * time.Millisecond
	}
	time.AfterFunc(delay, func() {
		if m.isClosing() {
			return
		}
		m.post(ownEvent{kind: evResync})
	})
}

func (m *ownershipManager) startCampaignLocked(shardID int) {
	if m.closing || m.paused || m.pausedFlag || !m.started || m.coord == nil {
		return
	}
	st := m.ensureShardLocked(shardID)
	if st.state != shardUnowned || st.leadership {
		return
	}
	st.campaignAttempt++
	attempt := st.campaignAttempt
	gen := m.sessionGen
	ctx, cancel := context.WithCancel(context.Background())
	st.campaignCancel = cancel
	election := m.coord.NewElection(shardID)
	st.election = election
	st.state = shardCampaigning
	m.activeCampaign++
	go func() {
		err := election.Campaign(ctx, m.cfg.instanceID)
		m.post(ownEvent{
			kind:            evCampaignResult,
			shardID:         shardID,
			campaignAttempt: attempt,
			sessionGen:      gen,
			election:        election,
			err:             err,
		})
	}()
}

func (m *ownershipManager) handleCampaignResultLocked(ev ownEvent) {
	if m.activeCampaign > 0 {
		m.activeCampaign--
	}
	st := m.shards[ev.shardID]
	if ev.err != nil {
		if st != nil && !m.closing && !m.paused && ev.sessionGen == m.sessionGen &&
			st.campaignAttempt == ev.campaignAttempt && st.state == shardCampaigning {
			st.state = shardUnowned
			st.campaignCancel = nil
			if st.desired {
				m.scheduleResyncLocked(100 * time.Millisecond)
			}
		}
		return
	}
	// Campaign 成功：只有 attempt、generation 均匹配且仍在竞选并需要该 shard 才能进入 Loading。
	valid := st != nil && !m.closing && !m.paused && ev.sessionGen == m.sessionGen &&
		st.campaignAttempt == ev.campaignAttempt && st.state == shardCampaigning && st.desired
	if !valid {
		// 迟到的成功（旧 attempt / 旧 session / Shutdown）必须用独立超时 Context Resign。
		m.startResign(ev.election)
		if st != nil && ev.sessionGen == m.sessionGen && st.campaignAttempt == ev.campaignAttempt &&
			st.state == shardCampaigning {
			st.state = shardUnowned
			st.campaignCancel = nil
			st.election = nil
			if st.desired && !m.closing && !m.paused {
				m.scheduleResyncLocked(100 * time.Millisecond)
			}
		}
		return
	}

	// 新所有权获取开始：分配新 Epoch（Activating/Loading/Owned 期间所有任务统一使用该 Epoch）。
	// Campaign 成功后先进入 Activating：etcd Txn 分配新 Fencing Token -> MySQL 激活 ->
	// 再次确认 Leadership 有效，只有全部成功才进入 Loading/Owned（设计 9.2）。
	st.campaignCancel = nil
	st.leadership = true
	st.state = shardActivating
	st.epoch++
	m.setEpoch(ev.shardID, st.epoch)
	m.setOwned(ev.shardID, false)
	st.election = ev.election
	st.fenceToken = 0
	st.tasks = make(map[string]struct{})
	st.pending = nil
	st.snapshotTasks = nil
	st.stage = stageNone
	st.loadAttempt++
	st.retryBackoff = 0
	st.retryToken++
	st.overflowCount = 0
	st.eventSeq = 0
	st.taskSeq = make(map[string]uint64)

	// 独立领导权监控协程。
	m.activeMonitor++
	mctx, mcancel := context.WithCancel(context.Background())
	st.monitorCancel = mcancel
	monGen, monAttempt, monEpoch := m.sessionGen, st.campaignAttempt, st.epoch
	el := ev.election
	go func() {
		err := el.WatchLeadership(mctx, m.cfg.instanceID)
		m.post(ownEvent{
			kind:            evLeaderLost,
			shardID:         ev.shardID,
			campaignAttempt: monAttempt,
			sessionGen:      monGen,
			epoch:           monEpoch,
			err:             err,
		})
	}()

	m.startFenceActivationLocked(st, el)
}

func (m *ownershipManager) handleLeaderLostLocked(ev ownEvent) {
	if m.activeMonitor > 0 {
		m.activeMonitor--
	}
	st := m.shards[ev.shardID]
	if st == nil {
		return
	}
	if ev.sessionGen != m.sessionGen || ev.campaignAttempt != st.campaignAttempt || ev.epoch != st.epoch {
		return
	}
	if !st.leadership || m.closing {
		return
	}
	wasLeader := st.state == shardActivating || st.state == shardLoading || st.state == shardOwned
	if wasLeader {
		metrics.OwnershipLost.WithLabelValues("leader_lost").Inc()
	}
	el := m.releaseShardLocked(ev.shardID)
	if wasLeader && el != nil {
		m.startResign(el)
	}
	if !m.closing && st.desired && !m.paused {
		m.scheduleResyncLocked(200 * time.Millisecond)
	}
}

func (m *ownershipManager) handleSessionLostLocked(ev ownEvent) {
	if ev.sessionGen != m.sessionGen || m.closing || m.paused {
		return
	}
	log.Error("etcd session lost, pause local scheduling and reconnect", zap.String("nodeID", m.cfg.nodeID))
	metrics.OwnershipLost.WithLabelValues("session_lost").Inc()
	m.paused = true
	m.setPaused(true)
	if m.watchCancel != nil {
		m.watchCancel()
		m.watchCancel = nil
	}
	for _, st := range m.shards {
		st.campaignAttempt++
		st.loadAttempt++
		st.retryToken++
		m.releaseShardLocked(st.shardID)
	}
	if m.coord != nil {
		_ = m.coord.Close()
		m.coord = nil
	}
	if !m.reconnecting {
		m.reconnecting = true
		oldGen := m.sessionGen
		go m.reconnectLoop(oldGen)
	}
}

// isClosing 检查会话是否已关闭
func (m *ownershipManager) isClosing() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.closingFlag
}

func (m *ownershipManager) reconnectLoop(oldGen uint64) {
	backoff := time.Second
	for {
		if m.isClosing() {
			return
		}
		coord, err := m.cfg.coordFactory()
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = coord.Register(ctx, m.member())
			cancel()
		}
		var snap cluster.MemberSnapshot
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			snap, err = coord.Snapshot(ctx)
			cancel()
		}
		if err == nil {
			if m.isClosing() {
				_ = coord.Close()
				return
			}
			m.post(ownEvent{kind: evReconnected, coord: coord, snap: snap, sessionGen: oldGen + 1})
			return
		}
		if coord != nil {
			_ = coord.Close()
		}
		t := time.NewTimer(backoff)
		select {
		case <-t.C:
			if backoff < 30*time.Second {
				backoff *= 2
				if backoff > 30*time.Second {
					backoff = 30 * time.Second
				}
			}
		case <-m.stopCh:
			t.Stop()
			return
		}
	}
}

func (m *ownershipManager) handleReconnectedLocked(ev ownEvent) {
	if m.closing || ev.coord == nil {
		if ev.coord != nil {
			_ = ev.coord.Close()
		}
		return
	}
	m.reconnecting = false
	if m.coord != nil {
		_ = m.coord.Close()
	}
	m.coord = ev.coord
	m.sessionGen = ev.sessionGen
	m.paused = false
	m.setPaused(false)
	m.startWatchLocked(m.coord, ev.snap, m.sessionGen)
	m.startSessionWatchLocked(m.coord, m.sessionGen)
	m.applyMembersLocked(ev.snap)
}
