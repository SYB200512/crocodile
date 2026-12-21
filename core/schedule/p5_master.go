package schedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	"github.com/labulaka521/crocodile/core/model"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/utils/define"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

const (
	defaultMasterRootWaitTimeout = 30 * time.Second
	defaultMasterQueryTimeout    = 3 * time.Second
	defaultMasterReconcilePoll   = 100 * time.Millisecond
	defaultMasterMaxRedispatch   = 2
	defaultRecoveryPageSize      = 100
	defaultRecoveryMaxPerRound   = 200
	defaultRecoveryConcurrency   = 4
	defaultUnknownLongThreshold  = 5 * time.Minute
)

// MasterExecutor 负责把 Master 的任务触发正式接入 Root/Node 执行状态机：
// 创建/读取 Root 与 Snapshot -> 持久化 DispatchNode -> 发送携带完整执行身份
// 的 TaskReq -> 处理 RPC 不确定结果（dispatch_uncertain + Query 对账 + 安全重投）
// -> 依据持久化节点聚合 Root 终态。
type MasterExecutor struct {
	// Dial 用于获取执行某个节点任务时应连接的 Worker 连接；为空时使用默认的
	// tryGetRCCConn（按任务路由策略）。
	Dial func(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error)
	// MaxRedispatch 限制同一节点在一次派发编排中的最大 RPC 重投次数（不清零节点台账）。
	MaxRedispatch int
	// RootWaitTimeout 等待 Root 收敛为终态的上限。
	RootWaitTimeout time.Duration
	// QueryTimeout 单次 QueryNodeExecution 的超时。
	QueryTimeout time.Duration
	// PollInterval 等待 Root 终态/节点终态时的轮询间隔。
	PollInterval time.Duration
	// RecoveryPageSize 恢复扫描分页大小。
	RecoveryPageSize int
	// RecoveryMaxPerRound 单轮恢复扫描最多处理的 Root 数量。
	RecoveryMaxPerRound int
	// RecoveryConcurrency 单个 Master 内并发恢复 Root 的上限。
	RecoveryConcurrency int
	// UnknownLongThreshold 判定 Unknown 长时间未收敛的阈值（仅监控/告警）。
	UnknownLongThreshold time.Duration

	recoverMu       sync.Mutex
	recoverInflight map[string]struct{}
	recoveryCursor  string
	taskLocksMu     sync.Mutex
	taskLocks       map[string]*sync.Mutex
}

// NewMasterExecutor 返回使用默认 Worker 路由的 Master 执行器。
func NewMasterExecutor() *MasterExecutor {
	return &MasterExecutor{}
}

func (e *MasterExecutor) maxRedispatch() int {
	if e != nil && e.MaxRedispatch > 0 {
		return e.MaxRedispatch
	}
	return defaultMasterMaxRedispatch
}

func (e *MasterExecutor) rootWaitTimeout() time.Duration {
	if e != nil && e.RootWaitTimeout > 0 {
		return e.RootWaitTimeout
	}
	return defaultMasterRootWaitTimeout
}

func (e *MasterExecutor) queryTimeout() time.Duration {
	if e != nil && e.QueryTimeout > 0 {
		return e.QueryTimeout
	}
	return defaultMasterQueryTimeout
}

func (e *MasterExecutor) pollInterval() time.Duration {
	if e != nil && e.PollInterval > 0 {
		return e.PollInterval
	}
	return defaultMasterReconcilePoll
}

func (e *MasterExecutor) dial(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
	if e != nil && e.Dial != nil {
		return e.Dial(ctx, nodeTaskID)
	}
	return defaultMasterDial(ctx, nodeTaskID)
}

func defaultMasterDial(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
	if Cron2 == nil {
		return nil, errors.New("schedule cache is not initialized")
	}
	rt, ok := Cron2.gettask(nodeTaskID)
	if !ok || rt == nil || rt.next == nil {
		return nil, fmt.Errorf("task %s is not loaded in schedule cache", nodeTaskID)
	}
	return tryGetRCCConn(ctx, rt.next)
}

func masterOwnerID() string {
	if config.CoreConf != nil && config.CoreConf.Schedule.NodeID != "" {
		return config.CoreConf.Schedule.NodeID
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		return "master"
	}
	return host
}

func ensureMasterShardOwnership(taskID string) error {
	if Cron2 == nil || Cron2.own == nil {
		// 单节点/未启用 etcd 分片时没有 ownershipManager，Fence Token 仍是唯一
		// 所有权依据（DispatchNode 内校验当前 active token）。
		return nil
	}
	if !Cron2.own.isOwnedShard(taskID) {
		metrics.StaleTokenRejected.WithLabelValues("master_ownership_guard").Inc()
		return fmt.Errorf("%w: master does not own shard of task %s", execution.ErrStaleFencingToken, taskID)
	}
	return nil
}

func currentShardToken(ctx context.Context, shardID int) (uint64, error) {
	fence, err := execution.NewMySQLShardFenceRepo().Get(ctx, shardID)
	if err != nil {
		return 0, err
	}
	if fence == nil || fence.CurrentToken == 0 {
		return 0, execution.ErrTokenNotActive
	}
	return fence.CurrentToken, nil
}

func rootIsTerminal(status execution.RootStatus) bool {
	switch status {
	case execution.RootSucceeded, execution.RootFailed, execution.RootCanceled, execution.RootSkipped:
		return true
	default:
		return false
	}
}

func nodeIsTerminal(status execution.NodeStatus) bool {
	switch status {
	case execution.NodeSucceeded, execution.NodeFailed, execution.NodeCanceled:
		return true
	default:
		return false
	}
}

// RunAutoRoot 通过 Root 创建事务创建（或幂等读取）auto Root，并驱动执行与聚合。
func (e *MasterExecutor) RunAutoRoot(ctx context.Context, taskID string, planTimeMs int64) (*execution.RootExecution, error) {
	if config.CoreConf != nil {
		if config.CoreConf.Schedule.DisableNewExecution {
			metrics.ExecutionIngressPaused.Inc()
			return nil, execution.ErrExecutionIngressPaused
		}
		if config.CoreConf.Schedule.LegacyExecutionPath {
			hasRoots, err := execution.TaskHasExecutionRoots(ctx, taskID)
			if err != nil {
				return nil, err
			}
			if !hasRoots {
				return nil, execution.ErrLegacyExecutionPathActive
			}
		}
	}
	key, err := execution.BuildAutoRootKey(taskID, planTimeMs)
	if err != nil {
		return nil, err
	}
	return e.createAndRunRoot(ctx, key)
}

func newExecutionCreationError() error {
	if config.CoreConf == nil {
		return nil
	}
	if config.CoreConf.Schedule.DisableNewExecution {
		metrics.ExecutionIngressPaused.Inc()
		return execution.ErrExecutionIngressPaused
	}
	if config.CoreConf.Schedule.LegacyExecutionPath {
		return execution.ErrLegacyExecutionPathActive
	}
	return nil
}

// RunAPIRequest 校验 v1 API 原始 JSON（manual/retry/compensate），按幂等规则
// 创建唯一 Root 并驱动执行。
func (e *MasterExecutor) RunAPIRequest(ctx context.Context, trigger execution.TriggerType, rawBody []byte) (*execution.RootExecution, error) {
	req, err := execution.ParseAPIRequestRaw(rawBody, trigger)
	if err != nil {
		return nil, err
	}
	return e.RunAPIRequestValidated(ctx, req)
}

// RunAPIRequestValidated 使用已完成原始 Body 校验的请求同步创建并驱动 Root。
func (e *MasterExecutor) RunAPIRequestValidated(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, error) {
	if req == nil {
		return nil, execution.ErrInvalidRequestParam
	}
	key, err := execution.BuildAPIRequestKey(req)
	if err != nil {
		return nil, err
	}
	if config.CoreConf != nil {
		if config.CoreConf.Schedule.DisableNewExecution {
			metrics.ExecutionIngressPaused.Inc()
			return nil, execution.ErrExecutionIngressPaused
		}
		if config.CoreConf.Schedule.LegacyExecutionPath {
			hasRoots, err := execution.TaskHasExecutionRoots(ctx, key.TaskID)
			if err != nil {
				return nil, err
			}
			if !hasRoots {
				return nil, execution.ErrLegacyExecutionPathActive
			}
		}
	}
	return e.createAndRunRoot(ctx, key)
}

// CreateAPIRequestValidated 是生产 HTTP API 的 Service 入口：完成幂等创建后，
// 对新创建的 Pending Root 异步走正常派发状态机；Queued/Skipped 由恢复扫描处理。
func (e *MasterExecutor) CreateAPIRequestValidated(ctx context.Context, req *execution.ValidatedAPIRequest) (*execution.RootExecution, bool, error) {
	if req == nil {
		return nil, false, execution.ErrInvalidRequestParam
	}
	if err := execution.ValidateRequestID(req.RequestID); err != nil {
		return nil, false, err
	}
	if err := execution.ValidateTaskID(req.TaskID); err != nil {
		return nil, false, err
	}
	key, err := execution.BuildAPIRequestKey(req)
	if err != nil {
		return nil, false, err
	}
	if err := ensureMasterShardOwnership(key.TaskID); err != nil {
		return nil, false, err
	}
	if gateErr := newExecutionCreationError(); gateErr != nil {
		// 幂等重放已存在的 API Root 不受新入口暂停/旧路径开关影响，但不创建新 Root。
		existing, getErr := execution.NewMySQLRootExecutionRepo().GetByIdempotencyKey(ctx, key.IdempotencyKey)
		if getErr == nil && existing != nil {
			return existing, false, nil
		}
		if getErr != nil && !errors.Is(getErr, execution.ErrNotFound) {
			return nil, false, getErr
		}
		return nil, false, gateErr
	}
	root, created, err := execution.NewRootCreator().CreateRootWithSnapshot(ctx, key, execution.PolicySkip)
	if err != nil {
		return nil, false, err
	}
	if root == nil {
		return nil, false, errors.New("execution: root creation returned nil root")
	}
	if created && root.Status == execution.RootPending {
		rootID := root.RootExecutionID
		go func() {
			if err := e.RunRoot(context.Background(), rootID); err != nil {
				log.Error("run API-created root failed", zap.String("root_execution_id", rootID), zap.Error(err))
			}
		}()
	}
	return root, created, nil
}

func (e *MasterExecutor) createAndRunRoot(ctx context.Context, key execution.RootKey) (*execution.RootExecution, error) {
	if err := ensureMasterShardOwnership(key.TaskID); err != nil {
		return nil, err
	}
	root, created, err := execution.NewRootCreator().CreateRootWithSnapshot(ctx, key, execution.PolicySkip)
	if err != nil {
		return nil, err
	}
	if root == nil {
		return nil, errors.New("execution: root creation returned nil root")
	}
	// 停机恢复水位：只在 Root 创建事务提交成功之后推进（auto 触发），
	// 保证「水位领先台账」的窗口不存在；Redis 写失败不影响幂等正确性。
	if key.Trigger == execution.TriggerAuto && key.PlanTimeMs > 0 {
		recordAutoPlanWatermark(key.TaskID, key.PlanTimeMs)
		// 冻结本次执行所用的 Cron 指纹，使 Redis 全丢后仍能区分
		// 「Cron 变更」与「普通配置修改（task.version 也会 +1）」。
		recordAutoRootCronFingerprint(root.RootExecutionID, key.TaskID)
	}
	shouldLog := created || !rootIsTerminal(root.Status)
	startMs := time.Now().UnixMilli()
	if err := e.RunRoot(ctx, root.RootExecutionID); err != nil {
		if cur, getErr := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID); getErr == nil && shouldLog && rootIsTerminal(cur.Status) {
			saveExecutionRootLog(context.Background(), masterTaskName(ctx, key.TaskID), cur, startMs, time.Now().UnixMilli())
		}
		return root, err
	}
	final, err := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
	if err != nil {
		return root, err
	}
	if final != nil && shouldLog && (rootIsTerminal(final.Status) || final.Status == execution.RootSkipped) {
		saveExecutionRootLog(context.Background(), masterTaskName(ctx, key.TaskID), final, startMs, time.Now().UnixMilli())
	}
	return final, nil
}

func masterTaskName(ctx context.Context, taskID string) string {
	task, err := model.GetTaskByID(ctx, taskID)
	if err == nil && task != nil && task.Name != "" {
		return task.Name
	}
	return taskID
}

// RunRoot 驱动一个已存在的 Root（待派发/运行中/未知/排队）到可收敛状态。
func (e *MasterExecutor) RunRoot(ctx context.Context, rootExecutionID string) error {
	roots := execution.NewMySQLRootExecutionRepo()
	root, err := roots.Get(ctx, rootExecutionID)
	if err != nil {
		return err
	}
	if err := ensureMasterShardOwnership(root.TaskID); err != nil {
		return err
	}
	switch root.Status {
	case execution.RootQueued:
		return nil
	case execution.RootSkipped, execution.RootSucceeded, execution.RootFailed, execution.RootCanceled:
		return nil
	}
	return e.executeRoot(ctx, root)
}

// RequestRootCancel 持久化取消请求，并向当前 Running/Dispatched 节点发送
// 身份感知的 CancelExecution RPC；最终状态由持久化节点事实聚合。
func (e *MasterExecutor) RequestRootCancel(ctx context.Context, rootExecutionID, reason string) (bool, error) {
	rootInfo, err := execution.NewMySQLRootExecutionRepo().Get(ctx, rootExecutionID)
	if err != nil {
		return false, err
	}
	if err := ensureMasterShardOwnership(rootInfo.TaskID); err != nil {
		return false, err
	}
	accepted, err := execution.NewMySQLRootExecutionRepo().RequestRootCancel(ctx, rootExecutionID, reason)
	if err != nil {
		return false, err
	}
	if !accepted {
		root, getErr := execution.NewMySQLRootExecutionRepo().Get(ctx, rootExecutionID)
		if getErr == nil && root != nil {
			// 终态不可覆盖，直接返回。
			return false, nil
		}
		return false, nil
	}
	root, err := execution.NewMySQLRootExecutionRepo().Get(ctx, rootExecutionID)
	if err != nil {
		return true, err
	}
	nodes, err := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, rootExecutionID)
	if err != nil {
		return true, err
	}
	for i := range nodes {
		n := nodes[i]
		if n.Status != execution.NodeDispatched && n.Status != execution.NodeRunning && n.Status != execution.NodeUnknown {
			continue
		}
		e.sendCancelNodeRPC(ctx, root, &n, reason)
	}
	_, _, _ = execution.AggregateRoot(ctx, rootExecutionID)
	return true, nil
}

func (e *MasterExecutor) sendCancelNodeRPC(ctx context.Context, root *execution.RootExecution, node *execution.NodeExecution, reason string) {
	conn, err := e.dial(ctx, node.TaskID)
	if err != nil {
		log.Warn("cancel node dial failed; ledger cancel intent remains authoritative",
			zap.String("node_execution_id", node.NodeExecutionID), zap.Error(err))
		return
	}
	qctx, cancel := context.WithTimeout(ctx, e.queryTimeout())
	defer cancel()
	_, err = pb.NewTaskClient(conn).CancelExecution(qctx, &pb.CancelNodeReq{
		NodeExecutionId: node.NodeExecutionID,
		RootExecutionId: root.RootExecutionID,
		FencingToken:    node.ExecutionToken,
		Reason:          reason,
	})
	if err != nil {
		log.Warn("cancel node rpc failed; ledger cancel intent remains authoritative",
			zap.String("node_execution_id", node.NodeExecutionID), zap.Error(err))
	}
}

func (e *MasterExecutor) executeRoot(ctx context.Context, root *execution.RootExecution) error {
	if root.CancelRequested {
		_, _, err := execution.AggregateRoot(ctx, root.RootExecutionID)
		return err
	}
	snap, err := execution.NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, root.RootExecutionID)
	if err != nil {
		return err
	}
	cfg, err := snap.DecodeSnapshotConfig()
	if err != nil {
		return err
	}
	nodeList, err := execution.NewMySQLNodeExecutionRepo().ListByRoot(ctx, root.RootExecutionID)
	if err != nil {
		return err
	}
	if len(nodeList) == 0 {
		_, _, err := execution.AggregateRoot(ctx, root.RootExecutionID)
		return err
	}
	byPath := make(map[string]*execution.NodeExecution, len(nodeList))
	for i := range nodeList {
		byPath[nodeList[i].NodePath] = &nodeList[i]
	}

	// 快照节点顺序固定为 parent... -> master -> child...；按父子并行策略分批。
	// 单节点重试 Root 只持久化了目标节点，快照配置仍保留源树结构；执行时只
	// 调度该 Root 实际存在的节点，避免把未展开的父/兄弟/子节点误判为缺失。
	retryNodeOnly := root.RetryKind == execution.RetryKindNode
	var parents, children []execution.SnapshotNodeConfig
	var master *execution.SnapshotNodeConfig
	parentParallel, childParallel := false, false
	for i := range cfg.Nodes {
		nc := cfg.Nodes[i]
		if retryNodeOnly {
			if _, ok := byPath[nc.NodePath]; !ok {
				continue
			}
		}
		switch nc.Role {
		case execution.NodeRoleParent:
			parents = append(parents, nc)
		case execution.NodeRoleMaster:
			c := nc
			master = &c
		case execution.NodeRoleChild:
			children = append(children, nc)
		}
	}
	if master != nil {
		parentParallel = master.ParentRunParallel
		childParallel = master.ChildRunParallel
	}

	failed := false
	blocked := false
	runGroup := func(group []execution.SnapshotNodeConfig, parallel bool) {
		if failed || blocked || len(group) == 0 {
			return
		}
		if parallel {
			type res struct {
				status execution.NodeStatus
				err    error
			}
			ch := make(chan res, len(group))
			for _, nc := range group {
				nc := nc
				node := byPath[nc.NodePath]
				if node == nil {
					ch <- res{err: fmt.Errorf("%w: node for path %s missing", execution.ErrSnapshotIncomplete, nc.NodePath)}
					continue
				}
				go func() {
					st, err := e.runNode(ctx, root, cfg, nc, node)
					ch <- res{status: st, err: err}
				}()
			}
			for i := 0; i < len(group); i++ {
				r := <-ch
				if r.err != nil && !errors.Is(r.err, context.Canceled) {
					// 传输/所有权/存储错误不等于业务失败：停止后续派发，
					// 但绝不能据此取消兄弟节点或伪造 Failed。
					log.Error("master node dispatch uncertain", zap.String("root_execution_id", root.RootExecutionID), zap.Error(r.err))
					blocked = true
				}
				if r.status == execution.NodeFailed {
					failed = true
				}
				if r.status != execution.NodeSucceeded && r.status != execution.NodeFailed && r.status != execution.NodeCanceled {
					// Running/Unknown/Dispatched/Pending：结果未确认，禁止继续派发后续层。
					blocked = true
				}
			}
			return
		}
		for _, nc := range group {
			node := byPath[nc.NodePath]
			if node == nil {
				log.Error("master node missing for path", zap.String("node_path", nc.NodePath))
				blocked = true
				return
			}
			st, err := e.runNode(ctx, root, cfg, nc, node)
			if err != nil && !errors.Is(err, context.Canceled) {
				log.Error("master node dispatch uncertain", zap.String("root_execution_id", root.RootExecutionID), zap.Error(err))
				blocked = true
				return
			}
			if st == execution.NodeFailed {
				failed = true
				return
			}
			if st != execution.NodeSucceeded && st != execution.NodeCanceled {
				// 节点仍在运行/未知/未确认：停止后续层派发，交由对账与聚合。
				blocked = true
				return
			}
		}
	}

	runGroup(parents, parentParallel)
	if !failed && !blocked && master != nil {
		if node := byPath[master.NodePath]; node != nil {
			st, err := e.runNode(ctx, root, cfg, *master, node)
			if err != nil && !errors.Is(err, context.Canceled) {
				log.Error("master node dispatch uncertain", zap.String("root_execution_id", root.RootExecutionID), zap.Error(err))
				blocked = true
			} else if st == execution.NodeFailed {
				failed = true
			} else if st != execution.NodeSucceeded && st != execution.NodeCanceled {
				blocked = true
			}
		}
	}
	if !failed && !blocked {
		runGroup(children, childParallel)
	}
	if failed {
		// 节点确定失败后取消其余未终态兄弟（不设置 root.cancel_requested，
		// 因此 Root 最终聚合为 Failed 而不是 Canceled）。
		needCancel, err := execution.CancelUnfinishedForFailure(ctx, root.RootExecutionID,
			fmt.Sprintf("canceled because another node failed in root %s", root.RootExecutionID))
		if err != nil {
			log.Error("cancel unfinished siblings failed", zap.String("root_execution_id", root.RootExecutionID), zap.Error(err))
		}
		for _, n := range needCancel {
			e.sendCancelNodeRPC(ctx, root, n, "sibling_failed")
		}
	}
	if _, _, err := execution.AggregateRoot(ctx, root.RootExecutionID); err != nil {
		return err
	}
	_, err = e.waitRootTerminal(ctx, root.RootExecutionID)
	return err
}

func (e *MasterExecutor) waitRootTerminal(ctx context.Context, rootID string) (*execution.RootExecution, error) {
	deadline := time.Now().Add(e.rootWaitTimeout())
	var last *execution.RootExecution
	for {
		root, _, err := execution.AggregateRoot(ctx, rootID)
		if err != nil {
			return nil, err
		}
		last = root
		if root != nil && (rootIsTerminal(root.Status) || root.Status == execution.RootUnknown) {
			// Unknown 不是终态，但继续阻塞等待不会产生进展；由下一次恢复
			// 扫描或显式业务重试/补偿收敛，避免恢复循环被单个 Unknown 卡住。
			return root, nil
		}
		if time.Now().After(deadline) {
			return last, nil
		}
		select {
		case <-ctx.Done():
			return last, ctx.Err()
		case <-time.After(e.pollInterval()):
		}
	}
}

// runNode 将单个节点从当前状态推进：Pending -> DispatchNode，Dispatched
// （历史不确定）-> 安全重投，Running -> 等待持久化终态；随后通过完整身份
// TaskReq 调用 Worker，并在传输不确定时对账。
func (e *MasterExecutor) runNode(ctx context.Context, root *execution.RootExecution,
	cfg *execution.SnapshotConfig, nc execution.SnapshotNodeConfig, node *execution.NodeExecution) (execution.NodeStatus, error) {

	if err := ensureMasterShardOwnership(root.TaskID); err != nil {
		return node.Status, err
	}
	nodes := execution.NewMySQLNodeExecutionRepo()
	cur := node
	if err := e.prepareNodeForDispatch(ctx, root, cur); err != nil {
		latest, getErr := nodes.Get(ctx, cur.NodeExecutionID)
		if getErr == nil && latest != nil {
			return latest.Status, err
		}
		return cur.Status, err
	}
	reloaded, err := nodes.Get(ctx, cur.NodeExecutionID)
	if err != nil {
		return cur.Status, err
	}
	cur = reloaded
	switch cur.Status {
	case execution.NodePending:
		return cur.Status, nil
	case execution.NodeRunning:
		latest, waitErr := e.waitNodeTerminal(ctx, cur.NodeExecutionID)
		if latest != nil {
			return latest.Status, waitErr
		}
		return execution.NodeRunning, waitErr
	case execution.NodeUnknown, execution.NodeSucceeded, execution.NodeFailed, execution.NodeCanceled:
		// Unknown 永不重派发；终态不复执行。
		return cur.Status, nil
	}
	// cur.Status == NodeDispatched：发送携带完整身份的 RunTask 并处理不确定性。
	return e.dispatchAndReconcile(ctx, root, cfg, nc, cur)
}

func (e *MasterExecutor) prepareNodeForDispatch(ctx context.Context, root *execution.RootExecution, node *execution.NodeExecution) error {
	nodes := execution.NewMySQLNodeExecutionRepo()
	switch node.Status {
	case execution.NodePending:
		token, err := currentShardToken(ctx, root.ShardID)
		if err != nil {
			return err
		}
		ok, err := nodes.DispatchNode(ctx, node.NodeExecutionID, token, masterOwnerID(), "")
		if err != nil {
			if errors.Is(err, execution.ErrNodeNotDispatchable) {
				return nil
			}
			return err
		}
		if !ok {
			return nil
		}
		return nil
	case execution.NodeDispatched:
		// Master 恢复/接管时发现历史 Dispatched：先主库确认仍为 Dispatched，
		// 再通过 RedispatchNode 升级到当前有效 token 并递增 attempt。
		latest, err := nodes.Get(ctx, node.NodeExecutionID)
		if err != nil {
			return err
		}
		if latest.Status != execution.NodeDispatched {
			return nil
		}
		token, err := currentShardToken(ctx, root.ShardID)
		if err != nil {
			return err
		}
		_, err = nodes.RedispatchNode(ctx, node.NodeExecutionID, token, "")
		if err != nil && !errors.Is(err, execution.ErrNodeNotDispatchable) {
			return err
		}
		return nil
	default:
		return nil
	}
}

func (e *MasterExecutor) waitNodeTerminal(ctx context.Context, nodeID string) (*execution.NodeExecution, error) {
	deadline := time.Now().Add(e.rootWaitTimeout())
	for {
		node, err := execution.NewMySQLNodeExecutionRepo().Get(ctx, nodeID)
		if err != nil {
			return nil, err
		}
		if nodeIsTerminal(node.Status) || node.Status == execution.NodeUnknown {
			return node, nil
		}
		if time.Now().After(deadline) {
			return node, nil
		}
		select {
		case <-ctx.Done():
			return node, ctx.Err()
		case <-time.After(e.pollInterval()):
		}
	}
}

func (e *MasterExecutor) dispatchAndReconcile(ctx context.Context, root *execution.RootExecution,
	cfg *execution.SnapshotConfig, nc execution.SnapshotNodeConfig, node *execution.NodeExecution) (execution.NodeStatus, error) {

	nodes := execution.NewMySQLNodeExecutionRepo()
	cur := node
	for try := 0; try <= e.maxRedispatch(); try++ {
		if err := ensureMasterShardOwnership(root.TaskID); err != nil {
			return cur.Status, err
		}
		token := cur.ExecutionToken
		attempt := cur.DispatchAttempt
		final, hadResp, rpcErr := e.runNodeRPC(ctx, root, nc, cur)
		if rpcErr == nil {
			if hadResp && final != nil {
				switch final.GetPhase() {
				case taskPhaseRejected:
					switch final.GetMessage() {
					case execution.ReasonRootCanceled:
						_, _, _ = execution.AggregateRoot(ctx, root.RootExecutionID)
						latest, err := nodes.Get(ctx, cur.NodeExecutionID)
						if err != nil {
							return execution.NodeDispatched, nil
						}
						return latest.Status, nil
					case execution.ReasonStaleFencingToken, execution.ReasonTokenNotActive, execution.ReasonShardFenceNotInitialized:
						return cur.Status, fmt.Errorf("%w: worker rejected dispatch: %s", execution.ErrStaleFencingToken, final.GetMessage())
					}
					// 其他确定性拒绝：不重投，不伪造终态，交由聚合/对账。
				case taskPhaseFinished, taskPhaseRunning:
					// Worker 已写台账或已有其他执行者；以主库持久化状态为准。
				}
			}
			latest, err := nodes.Get(ctx, cur.NodeExecutionID)
			if err != nil {
				return cur.Status, err
			}
			if latest.Status == execution.NodeRunning && final != nil && final.GetPhase() == taskPhaseFinished {
				// 终态回写可能仍在完成，后续聚合/轮询继续收敛。
				return execution.NodeRunning, nil
			}
			return latest.Status, nil
		}

		// 传输不确定：RPC 超时/断连/响应丢失绝不直接判 Failed 或盲目重执行。
		if errors.Is(rpcErr, context.Canceled) && ctx.Err() != nil {
			return cur.Status, ctx.Err()
		}
		ledgerCtx, cancel := context.WithTimeout(context.Background(), e.queryTimeout()+2*time.Second)
		marked, markErr := execution.MarkDispatchUncertain(ledgerCtx, cur.NodeExecutionID, root.RootExecutionID,
			token, attempt, rpcErr.Error())
		if markErr != nil {
			cancel()
			// 当前 token 已失效/失去所有权：停止派发，交由新 Owner 接管。
			return cur.Status, markErr
		}
		// QueryNodeExecution 对账（身份严格匹配）。
		qStatus, qMsg, qErr := e.queryNodeExecution(ledgerCtx, nc.TaskID, root, cur)
		cancel()
		if qErr == nil {
			metrics.RPCReconcile.WithLabelValues("success").Inc()
			log.Warn("dispatch uncertain reconciled with worker query",
				zap.String("root_execution_id", root.RootExecutionID),
				zap.String("node_execution_id", cur.NodeExecutionID),
				zap.Int("dispatch_attempt", attempt),
				zap.String("query_status", qStatus), zap.String("query_message", qMsg))
			switch execution.NodeStatus(qStatus) {
			case execution.NodeRunning, execution.NodeUnknown,
				execution.NodeSucceeded, execution.NodeFailed, execution.NodeCanceled:
				latest, getErr := nodes.Get(ctx, cur.NodeExecutionID)
				if getErr != nil {
					return execution.NodeDispatched, nil
				}
				return latest.Status, nil
			}
		} else {
			metrics.RPCReconcile.WithLabelValues("failure").Inc()
			log.Warn("dispatch uncertain query failed; relying on primary ledger readback",
				zap.String("node_execution_id", cur.NodeExecutionID), zap.Error(qErr))
		}

		// 只有主库读回仍为同一 attempt 的 Dispatched + dispatch_uncertain=1、
		// 当前 Owner token 有效且 Root 未取消/仍活动时，才允许同一节点安全重投。
		latest, err := nodes.Get(ctx, cur.NodeExecutionID)
		if err != nil {
			return cur.Status, err
		}
		if latest.Status != execution.NodeDispatched || latest.DispatchAttempt != attempt ||
			latest.ExecutionToken != token || !latest.DispatchUncertain || !marked && latest.DispatchUncertain == false {
			return latest.Status, nil
		}
		if try >= e.maxRedispatch() {
			return latest.Status, nil
		}
		freshRoot, err := execution.NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
		if err != nil {
			return latest.Status, err
		}
		if freshRoot.CancelRequested || (freshRoot.Status != execution.RootPending && freshRoot.Status != execution.RootRunning) {
			return latest.Status, nil
		}
		if err := ensureMasterShardOwnership(freshRoot.TaskID); err != nil {
			return latest.Status, err
		}
		nextToken, err := currentShardToken(ctx, freshRoot.ShardID)
		if err != nil {
			return latest.Status, err
		}
		ok, err := nodes.RedispatchNode(ctx, latest.NodeExecutionID, nextToken, "")
		if err != nil {
			if errors.Is(err, execution.ErrNodeNotDispatchable) || errors.Is(err, execution.ErrRootCanceled) {
				return latest.Status, nil
			}
			return latest.Status, err
		}
		if !ok {
			return latest.Status, nil
		}
		cur, err = nodes.Get(ctx, latest.NodeExecutionID)
		if err != nil {
			return latest.Status, err
		}
	}
	latest, err := nodes.Get(ctx, cur.NodeExecutionID)
	if err != nil {
		return cur.Status, err
	}
	return latest.Status, nil
}

func (e *MasterExecutor) queryNodeExecution(ctx context.Context, nodeTaskID string, root *execution.RootExecution,
	node *execution.NodeExecution) (string, string, error) {

	conn, err := e.dial(ctx, nodeTaskID)
	if err != nil {
		return "", "", err
	}
	qctx, cancel := context.WithTimeout(ctx, e.queryTimeout())
	defer cancel()
	resp, err := pb.NewTaskClient(conn).QueryNodeExecution(qctx, &pb.NodeQueryReq{
		NodeExecutionId: node.NodeExecutionID,
		RootExecutionId: root.RootExecutionID,
		FencingToken:    node.ExecutionToken,
	})
	if err != nil {
		return "", "", err
	}
	if resp.GetNodeExecutionId() != "" && resp.GetNodeExecutionId() != node.NodeExecutionID {
		return "", "", fmt.Errorf("%w: query response node identity mismatch", execution.ErrNodeIdentityMismatch)
	}
	return resp.GetStatus(), resp.GetMessage(), nil
}

// buildNodeTaskReq 构造携带完整执行身份的 TaskReq（设计 13.5）。
func buildNodeTaskReq(root *execution.RootExecution, nc execution.SnapshotNodeConfig, node *execution.NodeExecution) (*pb.TaskReq, error) {
	if root == nil || node == nil {
		return nil, execution.ErrInvalidRequestParam
	}
	if node.RootExecutionID != root.RootExecutionID || node.NodePath != nc.NodePath || node.TaskID != nc.TaskID {
		return nil, execution.ErrNodeIdentityMismatch
	}
	if node.SnapshotID != root.SnapshotID {
		return nil, execution.ErrSnapshotInvalid
	}
	return &pb.TaskReq{
		TaskId:          node.TaskID,
		TaskType:        int32(nc.TaskType),
		TaskData:        []byte(nc.TaskData),
		RootExecutionId: root.RootExecutionID,
		NodeExecutionId: node.NodeExecutionID,
		NodePath:        node.NodePath,
		SnapshotId:      node.SnapshotID,
		ShardId:         int32(node.ShardID),
		FencingToken:    node.ExecutionToken,
		DispatchAttempt: uint32(node.DispatchAttempt),
		TriggerType:     string(root.Trigger),
		PlanTimeMs:      root.PlanTimeMs,
	}, nil
}

// runNodeRPC 发送完整身份 TaskReq 并读取流式响应。返回 (finalResp, hadResp, err)；
// err != nil 表示传输层不确定（超时/断连/流异常），调用方不得直接判 Failed。
func (e *MasterExecutor) runNodeRPC(ctx context.Context, root *execution.RootExecution,
	nc execution.SnapshotNodeConfig, node *execution.NodeExecution) (*pb.TaskResp, bool, error) {

	req, err := buildNodeTaskReq(root, nc, node)
	if err != nil {
		return nil, false, err
	}
	conn, err := e.dial(ctx, nc.TaskID)
	if err != nil {
		return req2nil(req), false, fmt.Errorf("dial worker failed: %w", err)
	}
	taskctx := ctx
	var cancel context.CancelFunc
	if nc.Timeout > 0 {
		taskctx, cancel = context.WithTimeout(ctx, time.Duration(nc.Timeout)*time.Second)
		defer cancel()
	}
	stream, err := pb.NewTaskClient(conn).RunTask(taskctx, req)
	if err != nil {
		return nil, false, fmt.Errorf("RunTask call failed: %w", err)
	}
	var final *pb.TaskResp
	for {
		resp, recvErr := stream.Recv()
		if recvErr == io.EOF {
			return final, final != nil, nil
		}
		if recvErr != nil {
			return final, final != nil, fmt.Errorf("RunTask stream failed: %w", recvErr)
		}
		if resp == nil {
			continue
		}
		if resp.GetNodeExecutionId() != "" && resp.GetNodeExecutionId() != node.NodeExecutionID {
			return final, final != nil, fmt.Errorf("%w: response node identity mismatch", execution.ErrNodeIdentityMismatch)
		}
		if resp.GetRootExecutionId() != "" && resp.GetRootExecutionId() != root.RootExecutionID {
			return final, final != nil, fmt.Errorf("%w: response root identity mismatch", execution.ErrRootIdentityMismatch)
		}
		switch resp.GetPhase() {
		case taskPhaseFinished, taskPhaseRejected, taskPhaseRunning:
			final = resp
		}
	}
}

func req2nil(*pb.TaskReq) *pb.TaskResp { return nil }

func (e *MasterExecutor) recoveryPageSize() int {
	if e != nil && e.RecoveryPageSize > 0 {
		return e.RecoveryPageSize
	}
	if config.CoreConf != nil && config.CoreConf.Schedule.ExecutionRecoveryPageSize > 0 {
		return config.CoreConf.Schedule.ExecutionRecoveryPageSize
	}
	return defaultRecoveryPageSize
}

func (e *MasterExecutor) recoveryMaxPerRound() int {
	if e != nil && e.RecoveryMaxPerRound > 0 {
		return e.RecoveryMaxPerRound
	}
	if config.CoreConf != nil && config.CoreConf.Schedule.ExecutionRecoveryMaxPerRound > 0 {
		return config.CoreConf.Schedule.ExecutionRecoveryMaxPerRound
	}
	return defaultRecoveryMaxPerRound
}

func (e *MasterExecutor) recoveryConcurrency() int {
	if e != nil && e.RecoveryConcurrency > 0 {
		return e.RecoveryConcurrency
	}
	if config.CoreConf != nil && config.CoreConf.Schedule.ExecutionRecoveryConcurrency > 0 {
		return config.CoreConf.Schedule.ExecutionRecoveryConcurrency
	}
	return defaultRecoveryConcurrency
}

func (e *MasterExecutor) unknownLongThreshold() time.Duration {
	if e != nil && e.UnknownLongThreshold > 0 {
		return e.UnknownLongThreshold
	}
	if config.CoreConf != nil && config.CoreConf.Schedule.ExecutionUnknownLongThreshold.Duration > 0 {
		return config.CoreConf.Schedule.ExecutionUnknownLongThreshold.Duration
	}
	return defaultUnknownLongThreshold
}

func (e *MasterExecutor) tryClaimRecovery(rootExecutionID string) bool {
	e.recoverMu.Lock()
	defer e.recoverMu.Unlock()
	if e.recoverInflight == nil {
		e.recoverInflight = make(map[string]struct{})
	}
	if _, exists := e.recoverInflight[rootExecutionID]; exists {
		return false
	}
	e.recoverInflight[rootExecutionID] = struct{}{}
	return true
}

func (e *MasterExecutor) releaseRecovery(rootExecutionID string) {
	e.recoverMu.Lock()
	delete(e.recoverInflight, rootExecutionID)
	e.recoverMu.Unlock()
}

func (e *MasterExecutor) getRecoveryCursor() string {
	e.recoverMu.Lock()
	defer e.recoverMu.Unlock()
	return e.recoveryCursor
}

func (e *MasterExecutor) setRecoveryCursor(cursor string) {
	e.recoverMu.Lock()
	e.recoveryCursor = cursor
	e.recoverMu.Unlock()
}

// lockTaskRecovery 保证同一 Task（同一排队/并发控制域）下的 Root 恢复串行，
// 避免 Queued Root 在活跃 Root 完成前被并发晋升；不同 Task 允许有限并发。
func (e *MasterExecutor) lockTaskRecovery(taskID string) func() {
	e.taskLocksMu.Lock()
	if e.taskLocks == nil {
		e.taskLocks = make(map[string]*sync.Mutex)
	}
	l := e.taskLocks[taskID]
	if l == nil {
		l = &sync.Mutex{}
		e.taskLocks[taskID] = l
	}
	e.taskLocksMu.Unlock()
	l.Lock()
	return l.Unlock
}

func (e *MasterExecutor) recoverOneRoot(ctx context.Context, root *execution.RootExecution) {
	unlockTask := e.lockTaskRecovery(root.TaskID)
	defer unlockTask()
	start := time.Now()
	var err error
	switch root.Status {
	case execution.RootQueued:
		var promoted bool
		promoted, err = execution.PromoteQueuedRoot(ctx, root.RootExecutionID)
		if err == nil && promoted {
			err = e.RunRoot(ctx, root.RootExecutionID)
		}
	case execution.RootPending, execution.RootRunning, execution.RootUnknown:
		err = e.RunRoot(ctx, root.RootExecutionID)
	}
	metrics.RootRecoveryDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		if ctx.Err() != nil {
			metrics.RecoveryScanFailed.WithLabelValues("canceled").Inc()
			log.Warn("recover root interrupted by context cancellation",
				zap.String("root_execution_id", root.RootExecutionID),
				zap.String("status", string(root.Status)),
				zap.Error(err))
			return
		}
		metrics.RecoveryScanFailed.WithLabelValues("root").Inc()
		log.Error("recover root failed",
			zap.String("root_execution_id", root.RootExecutionID),
			zap.String("task_id", root.TaskID),
			zap.Int("shard_id", root.ShardID),
			zap.String("status", string(root.Status)),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err))
	}
}

func (e *MasterExecutor) refreshRecoveryMetrics(ctx context.Context) {
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := execution.CheckWritablePrimary(probeCtx); err != nil {
		metrics.MySQLPrimaryAvailable.Set(0)
		metrics.RecoveryScanFailed.WithLabelValues("primary_probe").Inc()
		log.Error("mysql primary writable probe failed", zap.Error(err))
		return
	}
	metrics.MySQLPrimaryAvailable.Set(1)
	threshold := e.unknownLongThreshold()
	cutoff := time.Now().Add(-threshold).UnixMilli()
	counts, err := execution.CollectExecutionStatusCounts(probeCtx, cutoff)
	if err != nil {
		metrics.RecoveryScanFailed.WithLabelValues("status_counts").Inc()
		log.Warn("collect execution status metrics failed", zap.Error(err))
		return
	}
	for status, count := range counts.Roots {
		metrics.RootStatusCount.WithLabelValues(string(status)).Set(float64(count))
	}
	for status, count := range counts.Nodes {
		metrics.NodeStatusCount.WithLabelValues(string(status)).Set(float64(count))
	}
	metrics.UnknownRoots.Set(float64(counts.Roots[execution.RootUnknown]))
	metrics.UnknownNodes.Set(float64(counts.Nodes[execution.NodeUnknown]))
	metrics.LongUnknown.WithLabelValues("root").Set(float64(counts.LongUnknownRoots))
	metrics.LongUnknown.WithLabelValues("node").Set(float64(counts.LongUnknownNodes))
	metrics.RecoveryQueueBacklog.Set(float64(counts.NonTerminalRoots))
	if counts.LongUnknownRoots > 0 || counts.LongUnknownNodes > 0 {
		log.Warn("long-lived unknown executions detected",
			zap.Int64("unknown_roots", counts.LongUnknownRoots),
			zap.Int64("unknown_nodes", counts.LongUnknownNodes),
			zap.Duration("threshold", threshold))
	}
}

// RecoverExecutionsOnce 扫描执行台账中的非终态 Root 并做最小化恢复：
// Queued -> 晋升尝试；Pending/Running/Unknown -> 依据持久化节点继续派发/对账/聚合。
// 仅处理当前 Master 拥有的 Shard。扫描按稳定主键游标分页，受单轮处理上限与
// 并发上限约束；单个 Root 失败仅记录日志与指标，不中断整轮扫描。
func (e *MasterExecutor) RecoverExecutionsOnce(ctx context.Context) error {
	start := time.Now()
	pageSize := e.recoveryPageSize()
	maxPerRound := e.recoveryMaxPerRound()
	concurrency := e.recoveryConcurrency()
	if concurrency < 1 {
		concurrency = 1
	}
	e.refreshRecoveryMetrics(ctx)

	after := e.getRecoveryCursor()
	startAfter := after
	wrapped := false
	processed := 0
	skippedOwnership := 0
	skippedInflight := 0
	exhausted := false

	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

scanLoop:
	for processed < maxPerRound {
		if err := ctx.Err(); err != nil {
			metrics.RecoveryScanTotal.WithLabelValues("canceled").Inc()
			metrics.RecoveryScanDuration.Observe(time.Since(start).Seconds())
			wg.Wait()
			return err
		}
		page, err := execution.ListRootsNeedingReconcilePage(ctx, -1, after, pageSize)
		if err != nil {
			metrics.RecoveryScanTotal.WithLabelValues("error").Inc()
			metrics.RecoveryScanFailed.WithLabelValues("list").Inc()
			metrics.RecoveryScanDuration.Observe(time.Since(start).Seconds())
			wg.Wait()
			log.Error("recovery scan list page failed", zap.String("after", after), zap.Error(err))
			return err
		}
		if len(page) == 0 {
			if after != "" && !wrapped {
				after = ""
				wrapped = true
				continue
			}
			exhausted = true
			break
		}
		for _, root := range page {
			after = root.RootExecutionID
			if processed >= maxPerRound {
				break scanLoop
			}
			if err := ctx.Err(); err != nil {
				metrics.RecoveryScanTotal.WithLabelValues("canceled").Inc()
				metrics.RecoveryScanDuration.Observe(time.Since(start).Seconds())
				wg.Wait()
				return err
			}
			if err := ensureMasterShardOwnership(root.TaskID); err != nil {
				skippedOwnership++
				continue
			}
			if !e.tryClaimRecovery(root.RootExecutionID) {
				skippedInflight++
				continue
			}
			processed++
			metrics.RecoveryScanProcessed.Inc()
			sem <- struct{}{}
			wg.Add(1)
			go func(r *execution.RootExecution) {
				defer wg.Done()
				defer func() {
					<-sem
					e.releaseRecovery(r.RootExecutionID)
				}()
				e.recoverOneRoot(ctx, r)
			}(root)
		}
		if len(page) < pageSize {
			if after != "" && !wrapped && processed < maxPerRound {
				after = ""
				wrapped = true
				continue
			}
			exhausted = true
			break
		}
	}

	if exhausted {
		e.setRecoveryCursor("")
	} else if processed >= maxPerRound {
		// 保存本轮游标，下一轮从这里继续，避免固定前缀阻塞后续 Root。
		e.setRecoveryCursor(after)
	} else {
		e.setRecoveryCursor(startAfter)
	}
	wg.Wait()
	dur := time.Since(start)
	metrics.RecoveryScanTotal.WithLabelValues("ok").Inc()
	metrics.RecoveryScanDuration.Observe(dur.Seconds())
	log.Info("recovery scan completed",
		zap.Int("processed", processed),
		zap.Int("skipped_ownership", skippedOwnership),
		zap.Int("skipped_inflight", skippedInflight),
		zap.Duration("duration", dur),
		zap.String("next_cursor", e.getRecoveryCursor()))
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return nil
}

// RecoverExecutionsLoop 周期性执行恢复扫描，用于 Master 重启后继续处理符合设计
// 条件的 Queued 晋升、Pending 派发与 Running/Unknown 聚合。ctx 取消后停止发起
// 新一轮扫描并等待当前扫描协程优雅退出。
func (e *MasterExecutor) RecoverExecutionsLoop(ctx context.Context) {
	interval := 30 * time.Second
	if config.CoreConf != nil && config.CoreConf.Schedule.ExecutionRecoveryInterval.Duration > 0 {
		interval = config.CoreConf.Schedule.ExecutionRecoveryInterval.Duration
	}
	runOnce := func() {
		scanCtx, cancel := context.WithTimeout(ctx, interval)
		defer cancel()
		if err := e.RecoverExecutionsOnce(scanCtx); err != nil && ctx.Err() == nil {
			log.Error("recovery scan failed", zap.Error(err))
		}
	}
	runOnce()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

// saveExecutionRootLog 将 Root 终态写入 crocodile_log 并关联 root_execution_id。
func saveExecutionRootLog(ctx context.Context, name string, root *execution.RootExecution, startMs, endMs int64) {
	if root == nil {
		return
	}
	status := -1
	if root.Status == execution.RootSucceeded || root.Status == execution.RootSkipped {
		status = 1
	}
	var trigger define.Trigger
	switch root.Trigger {
	case execution.TriggerAuto:
		trigger = define.Auto
	case execution.TriggerRetry:
		trigger = define.Retry
	case execution.TriggerCompensate:
		trigger = define.Compensate
	default:
		trigger = define.Manual
	}
	l := &define.Log{
		Name:            name,
		RunByTaskID:     root.TaskID,
		StartTime:       startMs,
		EndTime:         endMs,
		TotalRunTime:    int(endMs - startMs),
		Status:          status,
		Trigger:         trigger,
		ErrCode:         root.ResultCode,
		ErrMsg:          root.LastError,
		RootExecutionID: root.RootExecutionID,
	}
	if err := model.SaveLog(ctx, l); err != nil {
		log.Error("save execution root log failed", zap.String("root_execution_id", root.RootExecutionID), zap.Error(err))
	}
}

// runTaskViaExecution 是 task2.StartRun 的新执行路径：创建 Root 经状态机派发，
// 等待收敛后写入关联 RootExecutionID 的日志。原有 Redis 锁/旧 runTask 不再参与。
//
// planTimeMs 是本次触发对应的计划时间，由调用方从 FireEvent.FireTime 显式传入
// （Auto 触发），不再从 task2 共享字段读取，避免并发事件互相覆盖。
func (t *task2) runTaskViaExecution(trigger define.Trigger, requestID string, planTimeMs int64) {
	if config.CoreConf != nil && config.CoreConf.Schedule.DisableNewExecution {
		metrics.ExecutionIngressPaused.Inc()
		log.Warn("skip new execution task because ingress is paused",
			zap.String("taskid", t.id), zap.String("trigger", string(trigger)))
		return
	}
	startMs := time.Now().UnixMilli()
	if trigger != define.Auto || planTimeMs <= 0 {
		planTimeMs = startMs
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.ctxcancel = cancel
	defer cancel()

	exec := NewMasterExecutor()
	if Cron2 != nil && Cron2.newExecutor != nil {
		exec = Cron2.newExecutor()
	}
	var root *execution.RootExecution
	var err error
	if trigger == define.Auto {
		root, err = exec.RunAutoRoot(ctx, t.id, planTimeMs)
	} else {
		if requestID == "" {
			// 仅旧内部手动入口没有 API request_id 时生成一次本地请求标识；
			// 标准 API 入口必须由请求体显式提供 request_id。
			uid, uerr := execution.NewUUIDv4()
			if uerr != nil {
				log.Error("generate manual request id failed", zap.String("taskid", t.id), zap.Error(uerr))
				return
			}
			requestID = "legacy-manual-" + uid
		}
		raw, merr := json.Marshal(map[string]interface{}{
			"task_id":    t.id,
			"trigger":    string(execution.TriggerManual),
			"request_id": requestID,
		})
		if merr != nil {
			log.Error("marshal manual request failed", zap.String("taskid", t.id), zap.Error(merr))
			return
		}
		root, err = exec.RunAPIRequest(ctx, execution.TriggerManual, raw)
	}
	_ = root
	if err != nil {
		log.Error("run task via execution state machine failed", zap.String("taskid", t.id), zap.Error(err))
	}
}
