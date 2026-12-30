package schedule

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/metrics"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/tasktype"
	"go.uber.org/zap"
)

const (
	taskPhaseAccepted = "accepted"
	taskPhaseRunning  = "running"
	taskPhaseOutput   = "output"
	taskPhaseFinished = "finished"
	taskPhaseRejected = "rejected"
)

// getTaskRunner 是任务执行器工厂入口；默认使用 tasktype.GetDataRun，
// 测试可替换以验证接受事务提交边界与取消确认语义。
var getTaskRunner = tasktype.GetDataRun

// runTaskWithAcceptance 是 Worker 执行协议的主入口：身份校验 -> MySQL 主库
// 接受事务（fence -> Root -> Node）-> COMMIT 确认 -> 才允许启动执行器。
func (ts *TaskService) runTaskWithAcceptance(req *pb.TaskReq, stream pb.Task_RunTaskServer) error {
	rt := getWorkerRuntime()
	if rt == nil {
		return sendRejectedTask(stream, req, "", execution.ReasonExecutionStoreUnavailable)
	}
	workerID, workerRunID, leaseTTL, allowLegacy, store, ready := rt.snapshot()
	if missingExecutionIdentity(req) {
		if allowLegacy {
			// 只有显式开启兼容开关时才走旧路径，且不提供共享幂等/Fence 保证。
			return ts.runLegacyTask(req, stream)
		}
		return sendRejectedTask(stream, req, workerRunID, "invalid_state")
	}
	if store == nil || !ready {
		return sendRejectedTask(stream, req, workerRunID, execution.ReasonExecutionStoreUnavailable)
	}

	acceptReq := execution.NodeAcceptRequest{
		RootExecutionID: req.GetRootExecutionId(),
		NodeExecutionID: req.GetNodeExecutionId(),
		NodePath:        req.GetNodePath(),
		SnapshotID:      req.GetSnapshotId(),
		TaskID:          req.GetTaskId(),
		TaskType:        req.GetTaskType(),
		TaskData:        req.GetTaskData(),
		ShardID:         int(req.GetShardId()),
		FencingToken:    req.GetFencingToken(),
		DispatchAttempt: int(req.GetDispatchAttempt()),
		WorkerID:        workerID,
		WorkerRunID:     workerRunID,
		LeaseTTL:        leaseTTL,
	}
	decision, acceptErr := store.AcceptNode(stream.Context(), acceptReq)
	if decision.Action == "" {
		decision.Action = execution.AcceptUnavailable
		decision.Reason = execution.ReasonExecutionStoreUnavailable
	}

	switch decision.Action {
	case execution.AcceptExecute:
		if acceptErr != nil {
			// 双保险：未能确认 COMMIT 成功时绝不启动执行器。
			return sendRejectedTask(stream, req, workerRunID, execution.ReasonCommitUncertain)
		}
		metrics.WorkerAccepted.Inc()
		return ts.executeAcceptedNode(req, stream, rt, acceptReq, decision)

	case execution.AcceptReturnCached:
		node := decision.Node
		status := decision.Status
		exitCode := int32(0)
		origRunID := ""
		summary := ""
		if node != nil {
			status = node.Status
			exitCode = int32(node.ResultCode)
			origRunID = node.WorkerRunID
			summary = node.ResultSummary
		}
		if origRunID == "" {
			origRunID = workerRunID
		}
		_ = stream.Send(&pb.TaskResp{
			RootExecutionId: req.GetRootExecutionId(),
			NodeExecutionId: req.GetNodeExecutionId(),
			Phase:           taskPhaseFinished,
			Status:          string(status),
			ExitCode:        exitCode,
			WorkerRunId:     origRunID,
			DispatchAttempt: req.GetDispatchAttempt(),
			Message:         execution.ReasonCachedTerminal,
			Resp:            []byte(summary),
		})
		return nil

	case execution.AcceptAlreadyRunning:
		node := decision.Node
		origRunID := workerRunID
		if node != nil && node.WorkerRunID != "" {
			origRunID = node.WorkerRunID
		}
		_ = stream.Send(&pb.TaskResp{
			RootExecutionId: req.GetRootExecutionId(),
			NodeExecutionId: req.GetNodeExecutionId(),
			Phase:           taskPhaseRunning,
			Status:          string(execution.NodeRunning),
			WorkerRunId:     origRunID,
			DispatchAttempt: req.GetDispatchAttempt(),
			Message:         execution.ReasonAlreadyRunning,
		})
		return nil

	case execution.AcceptUnknown:
		_ = stream.Send(&pb.TaskResp{
			RootExecutionId: req.GetRootExecutionId(),
			NodeExecutionId: req.GetNodeExecutionId(),
			Phase:           taskPhaseFinished,
			Status:          string(execution.NodeUnknown),
			WorkerRunId:     workerRunID,
			DispatchAttempt: req.GetDispatchAttempt(),
			Message:         execution.ReasonUnknown,
		})
		return nil

	case execution.AcceptUnavailable:
		if acceptErr != nil {
			log.Error("task acceptance unavailable",
				zap.String("node_execution_id", req.GetNodeExecutionId()),
				zap.String("reason", wireAcceptReason(decision)),
				zap.Error(acceptErr))
		}
		return sendRejectedTask(stream, req, workerRunID, wireAcceptReason(decision))

	default: // all reject_* actions
		return sendRejectedTask(stream, req, workerRunID, wireAcceptReason(decision))
	}
}

func missingExecutionIdentity(req *pb.TaskReq) bool {
	return req.GetRootExecutionId() == "" ||
		req.GetNodeExecutionId() == "" ||
		req.GetNodePath() == "" ||
		req.GetSnapshotId() == "" ||
		req.GetTaskId() == "" ||
		req.GetShardId() < 0 ||
		req.GetFencingToken() == 0
}

func wireAcceptReason(decision execution.AcceptDecision) string {
	switch decision.Action {
	case execution.AcceptRejectStale:
		return execution.ReasonStaleFencingToken
	case execution.AcceptRejectNotActive:
		if decision.Reason == execution.ReasonShardFenceNotInitialized {
			return execution.ReasonShardFenceNotInitialized
		}
		return execution.ReasonTokenNotActive
	case execution.AcceptRejectRootCanceled:
		return execution.ReasonRootCanceled
	case execution.AcceptRejectRootNotActive:
		return execution.ReasonRootNotActive
	case execution.AcceptRejectInvalidState:
		switch decision.Reason {
		case execution.ReasonWorkerIdentityMismatch:
			return execution.ReasonWorkerIdentityMismatch
		case execution.ReasonInvalidRequest:
			return "invalid_state"
		default:
			return "invalid_state"
		}
	case execution.AcceptUnavailable:
		if decision.Reason != "" {
			return decision.Reason
		}
		return execution.ReasonExecutionStoreUnavailable
	default:
		if decision.Reason != "" {
			return decision.Reason
		}
		return "invalid_state"
	}
}

func sendRejectedTask(stream pb.Task_RunTaskServer, req *pb.TaskReq, workerRunID, reason string) error {
	err := stream.Send(&pb.TaskResp{
		RootExecutionId: req.GetRootExecutionId(),
		NodeExecutionId: req.GetNodeExecutionId(),
		Phase:           taskPhaseRejected,
		Status:          "",
		WorkerRunId:     workerRunID,
		DispatchAttempt: req.GetDispatchAttempt(),
		Message:         reason,
	})
	if err != nil {
		log.Error("send rejected TaskResp failed", zap.Error(err))
	}
	return nil
}

// executeAcceptedNode 只在接受事务已确认 COMMIT 成功后调用。
func (ts *TaskService) executeAcceptedNode(req *pb.TaskReq, stream pb.Task_RunTaskServer, rt *workerRuntime, acceptReq execution.NodeAcceptRequest, _ execution.AcceptDecision) error {
	workerID, workerRunID, leaseTTL, _, store, _ := rt.snapshot()
	spool := rt.getResultSpool()
	cache := ensureRunningCache()

	taskctx, taskcancel := context.WithCancel(stream.Context())
	defer taskcancel()

	entry := &runningEntry{
		nodeExecutionID: req.GetNodeExecutionId(),
		rootExecutionID: req.GetRootExecutionId(),
		taskID:          req.GetTaskId(),
		executionToken:  req.GetFencingToken(),
		workerRunID:     workerRunID,
		cancel:          taskcancel,
		done:            make(chan struct{}),
	}
	defer close(entry.done)
	if _, ok := cache.register(entry); !ok {
		// 本机已有同一 node_execution_id 在执行，绝不重复启动。
		return sendRejectedTask(stream, req, workerRunID, execution.ReasonAlreadyRunning)
	}
	defer cache.unregister(entry.nodeExecutionID, entry)

	renewCtx, renewCancel := context.WithCancel(context.Background())
	defer renewCancel()
	go renewLeaseLoop(renewCtx, store, entry, workerID, leaseTTL)

	sendFailed := false
	send := func(resp *pb.TaskResp) {
		if sendFailed {
			return
		}
		if err := stream.Send(resp); err != nil {
			log.Error("stream.Send failed", zap.Error(err))
			sendFailed = true
		}
	}
	send(&pb.TaskResp{
		RootExecutionId: req.GetRootExecutionId(),
		NodeExecutionId: req.GetNodeExecutionId(),
		Phase:           taskPhaseAccepted,
		Status:          string(execution.NodeRunning),
		WorkerRunId:     workerRunID,
		DispatchAttempt: req.GetDispatchAttempt(),
		Message:         execution.ReasonAccepted,
	})

	r, err := getTaskRunner(req)
	if err != nil {
		return ts.finishAcceptedNode(stream, store, spool, entry, req, workerID, workerRunID, taskcancel,
			nil, tasktype.DefaultExitCode, execution.NodeFailed, err.Error(), nil, &sendFailed)
	}
	log.Info("recv new task", zap.Any("taskid", req.GetTaskId()), zap.String("codetype", r.Type()),
		zap.String("node_execution_id", req.GetNodeExecutionId()))

	out := r.Run(taskctx)
	defer out.Close()

	buf := make([]byte, 1024)
	var pending []byte
	var tail []byte
	var summary bytes.Buffer
	var readErr error
	for {
		n, rerr := out.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			if pending != nil {
				send(&pb.TaskResp{
					RootExecutionId: req.GetRootExecutionId(),
					NodeExecutionId: req.GetNodeExecutionId(),
					Phase:           taskPhaseOutput,
					Status:          string(execution.NodeRunning),
					WorkerRunId:     workerRunID,
					DispatchAttempt: req.GetDispatchAttempt(),
					Resp:            pending,
				})
			}
			pending = chunk
			tail = appendTail(tail, chunk, 64)
			if summary.Len() < resultSummaryLimit {
				remain := resultSummaryLimit - summary.Len()
				if len(chunk) <= remain {
					summary.Write(chunk)
				} else {
					summary.Write(chunk[:remain])
				}
			}
		}
		if rerr != nil {
			if rerr != io.EOF {
				readErr = rerr
			}
			break
		}
	}

	exitCode := parseExitCodeFromTail(tail)
	canceled := entry.isCancelRequested()
	status := execution.NodeSucceeded
	lastErr := ""
	switch {
	case canceled && taskctx.Err() != nil:
		status = execution.NodeCanceled
		lastErr = "canceled"
	case readErr != nil:
		status = execution.NodeFailed
		lastErr = readErr.Error()
		pending = append(pending, []byte(readErr.Error()+"\n")...)
		if exitCode == 0 {
			exitCode = tasktype.DefaultExitCode
		}
	case taskctx.Err() != nil:
		// RPC 流断开导致的上下文取消：不是显式 CancelExecution，按失败落账。
		status = execution.NodeFailed
		lastErr = "rpc_context_canceled"
		if exitCode == 0 {
			exitCode = tasktype.DefaultExitCode
		}
	case exitCode == 0:
		status = execution.NodeSucceeded
	default:
		status = execution.NodeFailed
		if exitCode == tasktype.DefaultExitCode {
			lastErr = "exit code not parsed from task output"
		}
	}
	return ts.finishAcceptedNode(stream, store, spool, entry, req, workerID, workerRunID, taskcancel,
		pending, exitCode, status, lastErr, []byte(summary.String()), &sendFailed)
}

func (ts *TaskService) finishAcceptedNode(stream pb.Task_RunTaskServer, store workerExecutionStore, spool *resultSpool, entry *runningEntry,
	req *pb.TaskReq, workerID, workerRunID string, taskcancel context.CancelFunc,
	pending []byte, exitCode int, status execution.NodeStatus, lastErr string, summary []byte, sendFailed *bool) error {

	entry.mu.Lock()
	canceled := entry.cancelRequested
	entry.mu.Unlock()
	if canceled && status != execution.NodeCanceled {
		status = execution.NodeCanceled
		if lastErr == "" {
			lastErr = "canceled"
		}
	}
	summaryStr := strings.TrimSpace(string(summary))
	if len(summaryStr) > resultSummaryLimit {
		summaryStr = summaryStr[:resultSummaryLimit]
	}

	// 先在本地可靠暂存最终结果（原子写入），再尝试写回 MySQL 权威台账。
	// 数据库短暂不可用时任务结果不会丢失，后续由后台/重启恢复按身份幂等重试；
	// 本地暂存不是权威执行状态，不参与 Accept/Query 决策。
	now := time.Now().UnixMilli()
	spoolRec := &spooledNodeResult{
		NodeExecutionID: req.GetNodeExecutionId(),
		RootExecutionID: req.GetRootExecutionId(),
		WorkerID:        workerID,
		WorkerRunID:     workerRunID,
		ExecutionToken:  req.GetFencingToken(),
		Status:          string(status),
		ResultCode:      exitCode,
		ResultSummary:   summaryStr,
		LastError:       lastErr,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	staged := false
	if spool != nil {
		unlock := spool.lock(spoolRec.lockKey())
		defer unlock()
		if err := spool.Save(spoolRec); err != nil {
			log.Error("stage worker execution result locally failed",
				zap.String("node_execution_id", req.GetNodeExecutionId()),
				zap.Error(err))
		} else {
			staged = true
		}
	}

	finishCtx, finishCancel := context.WithTimeout(context.Background(), 10*time.Second)
	finished, finishErr := store.FinishNode(finishCtx, execution.NodeFinishRequest{
		NodeExecutionID: req.GetNodeExecutionId(),
		RootExecutionID: req.GetRootExecutionId(),
		WorkerID:        workerID,
		WorkerRunID:     workerRunID,
		ExecutionToken:  req.GetFencingToken(),
		Status:          status,
		ResultCode:      exitCode,
		ResultSummary:   summaryStr,
		LastError:       lastErr,
	})
	finishCancel()
	confirmed := finishErr == nil && finished
	if confirmed {
		if staged {
			if err := spool.Delete(spoolRec); err != nil {
				log.Error("delete confirmed worker result spool file failed",
					zap.String("node_execution_id", req.GetNodeExecutionId()), zap.Error(err))
			}
		}
	} else if staged {
		spool.recordFinishFailure(spoolRec, finished, finishErr, time.Now().UnixMilli())
		log.Error("finish node execution ledger write-back not confirmed; result staged locally for retry",
			zap.String("node_execution_id", req.GetNodeExecutionId()),
			zap.Bool("finished", finished),
			zap.Bool("dead_lettered", spoolRec.DeadLettered),
			zap.String("dead_letter_reason", spoolRec.DeadLetterReason),
			zap.Error(finishErr))
	} else {
		log.Error("finish node execution ledger write-back not confirmed and local staging failed",
			zap.String("node_execution_id", req.GetNodeExecutionId()),
			zap.Bool("finished", finished), zap.Error(finishErr))
	}

	message := "finished"
	switch {
	case confirmed && status == execution.NodeCanceled:
		message = "canceled"
	case confirmed && lastErr != "":
		message = lastErr
	case confirmed:
		message = "finished"
	case !staged:
		message = "result_not_persisted"
	default:
		message = "finish_confirmation_failed"
	}
	if sendFailed == nil || *sendFailed {
		return nil
	}
	final := &pb.TaskResp{
		RootExecutionId: req.GetRootExecutionId(),
		NodeExecutionId: req.GetNodeExecutionId(),
		Phase:           taskPhaseFinished,
		Status:          string(status),
		ExitCode:        int32(exitCode),
		WorkerRunId:     workerRunID,
		DispatchAttempt: req.GetDispatchAttempt(),
		Message:         message,
		Resp:            pending,
	}
	if err := stream.Send(final); err != nil {
		log.Error("stream.Send final failed", zap.Error(err))
	}
	return nil
}

func renewLeaseLoop(ctx context.Context, store workerExecutionStore, entry *runningEntry, workerID string, leaseTTL time.Duration) {
	interval := leaseTTL / 3
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			renewCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			leaseExpireAt := time.Now().Add(leaseTTL).UnixMilli()
			renewed, err := store.RenewNodeLease(renewCtx, entry.nodeExecutionID, workerID, entry.workerRunID, entry.executionToken, leaseExpireAt)
			cancel()
			if err != nil {
				log.Error("renew node lease failed",
					zap.String("node_execution_id", entry.nodeExecutionID), zap.Error(err))
				continue
			}
			if !renewed {
				log.Warn("node lease renewal rejected by ledger",
					zap.String("node_execution_id", entry.nodeExecutionID))
				return
			}
		}
	}
}

func appendTail(tail, chunk []byte, keep int) []byte {
	if len(chunk) >= keep {
		return append(tail[:0], chunk[len(chunk)-keep:]...)
	}
	if len(tail)+len(chunk) > keep {
		tail = tail[len(tail)+len(chunk)-keep:]
	}
	return append(tail, chunk...)
}

// parseExitCodeFromTail 与 Master 既有约定一致：任务输出最后 5 字节是退出码。
func parseExitCodeFromTail(tail []byte) int {
	if len(tail) < 5 {
		return tasktype.DefaultExitCode
	}
	s := strings.TrimSpace(string(tail[len(tail)-5:]))
	code, err := strconv.Atoi(s)
	if err != nil {
		return tasktype.DefaultExitCode
	}
	return code
}

// runLegacyTask 保留旧 Worker 执行路径，仅在显式开启
// Client.AllowLegacyUnidentifiedTask 时使用；该路径没有共享执行台账与 Fence 保证。
func (ts *TaskService) runLegacyTask(req *pb.TaskReq, stream pb.Task_RunTaskServer) error {
	r, err := getTaskRunner(req)
	if err != nil {
		if sendErr := stream.Send(&pb.TaskResp{Resp: []byte(err.Error())}); sendErr != nil {
			log.Error("Send failed", zap.Error(sendErr))
		}
		return nil
	}
	log.Warn("legacy unidentified task execution path in use (no shared fence guarantee)",
		zap.String("task_id", req.GetTaskId()))
	taskctx, taskcancel := context.WithCancel(stream.Context())
	defer taskcancel()
	cache := ensureRunningCache()
	key := "legacy:" + req.GetTaskId()
	entry := &runningEntry{nodeExecutionID: key, taskID: req.GetTaskId(), workerRunID: "legacy", cancel: taskcancel, done: make(chan struct{})}
	if _, ok := cache.register(entry); !ok {
		return sendRejectedTask(stream, req, "legacy", "already_running")
	}
	defer func() {
		cache.unregister(key, entry)
		close(entry.done)
	}()
	out := r.Run(taskctx)
	defer out.Close()

	buf := make([]byte, 1024)
	for {
		n, err := out.Read(buf)
		if err != nil {
			if err == io.EOF {
				return nil
			}
			log.Error("Read failed From", zap.Error(err))
			if sendErr := stream.Send(&pb.TaskResp{Resp: []byte(err.Error() + fmt.Sprintf("%3d", tasktype.DefaultExitCode))}); sendErr != nil {
				log.Error("Send failed", zap.Error(sendErr))
			}
			return nil
		}
		if n > 0 {
			resp := pb.TaskResp{Resp: buf[:n]}
			if err := stream.Send(&resp); err != nil {
				log.Error("stream.Send failed", zap.Error(err))
				return nil
			}
		}
	}
}
