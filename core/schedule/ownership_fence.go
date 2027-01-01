package schedule

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"github.com/labulaka521/crocodile/core/schedule/cluster"
	"go.uber.org/zap"
)

const fenceActivationTimeout = 10 * time.Second

// failClosedFenceRepo is used when no ShardFenceRepository is configured. It
// rejects every activation so a shard can never become Owned without a
// confirmed MySQL primary fence row update.
type failClosedFenceRepo struct{}

func (failClosedFenceRepo) Activate(context.Context, int, uint64, string, string) (bool, error) {
	return false, execution.ErrExecutionStoreUnavailable
}

func (failClosedFenceRepo) Get(context.Context, int) (*execution.ShardFence, error) {
	return nil, execution.ErrExecutionStoreUnavailable
}

func (failClosedFenceRepo) LockAndCheck(context.Context, *sql.Tx, int, uint64) error {
	return execution.ErrExecutionStoreUnavailable
}

// startFenceActivationLocked launches the strict activation sequence after a
// successful Campaign:
//
//	etcd Txn allocate new token
//	-> MySQL primary Activate(new token)
//	-> ConfirmLeadership still valid
//	-> post evFenceResult
//
// Only a successful evFenceResult transitions the shard to Loading/Owned.
func (m *ownershipManager) startFenceActivationLocked(st *shardLocalState, el cluster.ShardElection) {
	if el == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), fenceActivationTimeout)
	st.fenceCancel = cancel
	m.activeFence++
	shardID := st.shardID
	attempt := st.campaignAttempt
	gen := st.epoch
	sessionGen := m.sessionGen
	ownerNode := m.cfg.nodeID
	ownerInstance := m.cfg.instanceID
	fenceRepo := m.cfg.fenceRepo
	go func() {
		token, err := el.AllocateFenceToken(ctx)
		if err == nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			} else {
				var activated bool
				activated, err = fenceRepo.Activate(ctx, shardID, token, ownerNode, ownerInstance)
				if err == nil && !activated {
					err = fmt.Errorf("%w: MySQL fence activation rejected token %d", execution.ErrTokenNotActive, token)
				}
				if err == nil {
					if cErr := el.ConfirmLeadership(ctx, ownerInstance); cErr != nil {
						err = cErr
					}
				}
			}
		}
		cancel()
		m.post(ownEvent{
			kind:            evFenceResult,
			shardID:         shardID,
			campaignAttempt: attempt,
			sessionGen:      sessionGen,
			epoch:           gen,
			fenceToken:      token,
			err:             err,
		})
	}()
}

// handleFenceResultLocked 处理 fence activation 结果事件，根据结果更新 shard 状态。
// 如果 fence activation 成功，将 shard 状态设置为 Loading/Owned。
// 如果失败，根据错误类型记录指标并尝试重新启动 fence activation。
// 如果 fence activation 已完成，直接返回。
func (m *ownershipManager) handleFenceResultLocked(ev ownEvent) {
	if m.activeFence > 0 {
		m.activeFence--
	}
	st := m.shards[ev.shardID]
	if st == nil {
		return
	}
	valid := !m.closing && !m.paused && ev.sessionGen == m.sessionGen &&
		st.campaignAttempt == ev.campaignAttempt && st.epoch == ev.epoch &&
		st.state == shardActivating && st.leadership && st.desired
	if !valid {
		return
	}
	st.fenceCancel = nil
	if ev.err != nil {
		metrics.FenceActivateFailure.WithLabelValues(metrics.ErrorType(ev.err)).Inc()
		log.Error("shard fence activation failed, abandon leadership",
			zap.Int("shard", ev.shardID), zap.String("nodeID", m.cfg.nodeID), zap.Error(ev.err))
		wasLeader := st.leadership
		el := m.releaseShardLocked(ev.shardID)
		if wasLeader && el != nil {
			m.startResign(el)
		}
		if !m.closing && st.desired && !m.paused {
			m.scheduleResyncLocked(500 * time.Millisecond)
		}
		return
	}
	st.fenceToken = ev.fenceToken
	st.activatedAt = time.Now()
	st.state = shardLoading
	metrics.OwnershipTakeover.Inc()
	m.submitLoadLocked(st)
}
