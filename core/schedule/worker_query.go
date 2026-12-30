package schedule

import (
	"context"
	"errors"
	"time"

	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// QueryNodeExecution 只读 Worker 共享执行台账（MySQL 主库）返回权威持久化状态，
// 不依赖进程内 runningtask，也不触发任何执行。
func (ts *TaskService) QueryNodeExecution(ctx context.Context, req *pb.NodeQueryReq) (*pb.NodeQueryResp, error) {
	if req.GetNodeExecutionId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node_execution_id_required")
	}
	rt := getWorkerRuntime()
	if rt == nil {
		return nil, status.Error(codes.Unavailable, execution.ReasonExecutionStoreUnavailable)
	}
	_, _, _, _, store, ready := rt.snapshot()
	if store == nil || !ready {
		return nil, status.Error(codes.Unavailable, execution.ReasonExecutionStoreUnavailable)
	}
	node, err := store.Get(ctx, req.GetNodeExecutionId())
	if err != nil {
		if errors.Is(err, execution.ErrNotFound) {
			return &pb.NodeQueryResp{
				NodeExecutionId: req.GetNodeExecutionId(),
				Status:          "",
				Message:         "not_found",
			}, nil
		}
		log.Error("query node execution failed", zap.String("node_execution_id", req.GetNodeExecutionId()), zap.Error(err))
		return nil, status.Error(codes.Unavailable, execution.ReasonExecutionStoreUnavailable)
	}
	if req.GetRootExecutionId() != "" && node.RootExecutionID != req.GetRootExecutionId() {
		return nil, status.Error(codes.InvalidArgument, execution.ReasonNodeIdentityMismatch)
	}
	resp := &pb.NodeQueryResp{
		NodeExecutionId: node.NodeExecutionID,
		Status:          string(node.Status),
		ExitCode:        int32(node.ResultCode),
		ResultSummary:   node.ResultSummary,
		WorkerRunId:     node.WorkerRunID,
	}
	switch node.Status {
	case execution.NodePending, execution.NodeDispatched:
		resp.Message = "not_accepted"
	case execution.NodeRunning:
		if node.CancelRequested {
			resp.Message = "running_cancel_requested"
		} else {
			resp.Message = "running"
		}
	case execution.NodeUnknown:
		if node.LastError != "" {
			resp.Message = node.LastError
		} else {
			resp.Message = "unknown"
		}
	case execution.NodeSucceeded, execution.NodeFailed, execution.NodeCanceled:
		if node.LastError != "" {
			resp.Message = node.LastError
		} else {
			resp.Message = "terminal"
		}
	}
	return resp, nil
}

// CancelExecution 对单个节点执行取消协议：
//  1. 在 MySQL 主库事务内按 shard_fence -> Root -> Node 锁序校验并持久化取消意图；
//  2. Dispatched 节点直接 CAS Dispatched->Canceled；
//  3. Running 节点：仅由本 Worker 当前实例通过本地 map 取消进程，等待执行器
//     实际终止并完成台账确认后再返回终态；无法确认时保持 Running/cancel_requested=1；
//  4. 已经发生的 Succeeded/Failed/Canceled 终态绝不覆盖。
func (ts *TaskService) CancelExecution(ctx context.Context, req *pb.CancelNodeReq) (*pb.CancelNodeResp, error) {
	if req.GetNodeExecutionId() == "" || req.GetRootExecutionId() == "" || req.GetFencingToken() == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	rt := getWorkerRuntime()
	if rt == nil {
		return nil, status.Error(codes.Unavailable, execution.ReasonExecutionStoreUnavailable)
	}
	workerID, _, _, _, store, ready := rt.snapshot()
	if store == nil || !ready {
		return nil, status.Error(codes.Unavailable, execution.ReasonExecutionStoreUnavailable)
	}
	result, err := store.CancelNodeExecution(ctx, execution.NodeCancelRequest{
		NodeExecutionID: req.GetNodeExecutionId(),
		RootExecutionID: req.GetRootExecutionId(),
		FencingToken:    req.GetFencingToken(),
		Reason:          req.GetReason(),
	})
	if err != nil {
		if errors.Is(err, execution.ErrInvalidRequestParam) {
			return nil, status.Error(codes.InvalidArgument, "invalid_request")
		}
		log.Error("cancel node execution failed", zap.String("node_execution_id", req.GetNodeExecutionId()), zap.Error(err))
		return nil, status.Error(codes.Unavailable, execution.ReasonExecutionStoreUnavailable)
	}
	node := result.Node
	switch result.Outcome {
	case execution.NodeCancelOutcomeNotFound:
		return &pb.CancelNodeResp{Status: "", Message: "not_found"}, nil
	case execution.NodeCancelOutcomeIdentityMismatch:
		return &pb.CancelNodeResp{Status: "", Message: "node_identity_mismatch"}, nil
	case execution.NodeCancelOutcomeStaleToken:
		return &pb.CancelNodeResp{Status: "", Message: execution.ReasonStaleFencingToken}, nil
	case execution.NodeCancelOutcomeTokenNotActive:
		msg := execution.ReasonTokenNotActive
		if result.Reason == execution.ReasonShardFenceNotInitialized {
			msg = execution.ReasonShardFenceNotInitialized
		}
		return &pb.CancelNodeResp{Status: "", Message: msg}, nil
	case execution.NodeCancelOutcomeDispatchedCanceled:
		return &pb.CancelNodeResp{Status: string(execution.NodeCanceled), Message: "canceled_before_accept"}, nil
	case execution.NodeCancelOutcomeAlreadyTerminal:
		statusStr := ""
		msg := "terminal_not_overwritten"
		if node != nil {
			statusStr = string(node.Status)
			if node.Status == execution.NodeCanceled {
				msg = "already_canceled"
			}
		}
		return &pb.CancelNodeResp{Status: statusStr, Message: msg}, nil
	case execution.NodeCancelOutcomeNotDispatched:
		statusStr := ""
		if node != nil {
			statusStr = string(node.Status)
		}
		return &pb.CancelNodeResp{Status: statusStr, Message: "not_dispatched"}, nil
	case execution.NodeCancelOutcomeUnknown:
		return &pb.CancelNodeResp{Status: string(execution.NodeUnknown), Message: "cancel_requested_unknown"}, nil
	case execution.NodeCancelOutcomeRunningRequested:
		return ts.cancelLocalRunning(ctx, store, workerID, req, node)
	default:
		return &pb.CancelNodeResp{Status: "", Message: "invalid_state"}, nil
	}
}

func (ts *TaskService) cancelLocalRunning(ctx context.Context, store workerExecutionStore, workerID string,
	req *pb.CancelNodeReq, node *execution.NodeExecution) (*pb.CancelNodeResp, error) {

	persistedStatus := string(execution.NodeRunning)
	if node != nil && node.Status != "" {
		persistedStatus = string(node.Status)
	}
	cache := ensureRunningCache()
	entry, ok := cache.get(req.GetNodeExecutionId())
	if !ok || node == nil || node.WorkerID != workerID || entry.workerRunID != node.WorkerRunID ||
		entry.executionToken != node.ExecutionToken {
		// 无法定位本机对应的执行实例：保留 Running + cancel_requested=1，
		// 由租约过期转 Unknown，不伪造 Canceled。
		if node != nil && node.WorkerID != workerID {
			return &pb.CancelNodeResp{Status: persistedStatus, Message: "cancel_requested_worker_not_found"}, nil
		}
		return &pb.CancelNodeResp{Status: persistedStatus, Message: "cancel_requested_unconfirmed"}, nil
	}
	entry.markCancelRequested()
	entry.cancel()

	wait := defaultCancelWaitTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remain := time.Until(deadline); remain > 0 && remain < wait {
			wait = remain
		}
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-entry.done:
		// 执行器实际终止后重新读取主库确认最终持久化状态。
		queryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		finalNode, err := store.Get(queryCtx, req.GetNodeExecutionId())
		if err != nil {
			if errors.Is(err, execution.ErrNotFound) {
				return &pb.CancelNodeResp{Status: persistedStatus, Message: "cancel_requested_unconfirmed"}, nil
			}
			return &pb.CancelNodeResp{Status: persistedStatus, Message: "cancel_requested_unconfirmed"}, nil
		}
		finalStatus := string(finalNode.Status)
		msg := "cancel_requested_unconfirmed"
		if finalNode.Status == execution.NodeCanceled || finalNode.Status == execution.NodeSucceeded ||
			finalNode.Status == execution.NodeFailed || finalNode.Status == execution.NodeUnknown {
			msg = "cancel_confirmed"
		}
		return &pb.CancelNodeResp{Status: finalStatus, Message: msg}, nil
	case <-timer.C:
		return &pb.CancelNodeResp{Status: persistedStatus, Message: "cancel_requested_unconfirmed"}, nil
	case <-ctx.Done():
		return &pb.CancelNodeResp{Status: persistedStatus, Message: "cancel_requested_unconfirmed"}, nil
	}
}
