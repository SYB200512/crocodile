package execution

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// runP5ReviewNodeRetryEligibilityAndIdempotency 复用已有测试的数据库/连接池，
// 避免每个新增场景都新建连接池导致测试环境连接数溢出。
func runP5ReviewNodeRetryEligibilityAndIdempotency(t *testing.T) {
	ctx := context.Background()
	creator := NewRootCreator()
	repo := NewMySQLNodeExecutionRepo()

	src, nodes := p5CreateRoot(t, "req-p5r-src", PolicyAllow)
	nodeBody := func(reqID, nodeID string) RootKey {
		return p5RetryKey(t, TriggerRetry, fmt.Sprintf(
			`{"task_id":"100","request_id":"%s","retry_of_root_execution_id":"%s","retry_of_node_execution_id":"%s"}`,
			reqID, src.RootExecutionID, nodeID))
	}

	// Pending node is not eligible.
	if _, _, err := creator.CreateRootWithSnapshot(ctx, nodeBody("req-p5r-pending", nodes[0].NodeExecutionID), PolicyAllow); !errors.Is(err, ErrRetryTargetNotEligible) {
		t.Fatalf("retry Pending node err = %v, want ErrRetryTargetNotEligible", err)
	}
	// Dispatched node is not eligible.
	p5DispatchAll(t, src, nodes, 7)
	if _, _, err := creator.CreateRootWithSnapshot(ctx, nodeBody("req-p5r-dispatched", nodes[0].NodeExecutionID), PolicyAllow); !errors.Is(err, ErrRetryTargetNotEligible) {
		t.Fatalf("retry Dispatched node err = %v, want ErrRetryTargetNotEligible", err)
	}
	// Running node is not eligible.
	decision, err := repo.AcceptNode(ctx, batch4AcceptReq(src, *mustGetNode(t, nodes[0].NodeExecutionID), 7, "worker-1", "run-p5r-0"))
	if err != nil || decision.Action != AcceptExecute {
		t.Fatalf("AcceptNode(node0) = (%+v, %v)", decision, err)
	}
	if _, _, err := creator.CreateRootWithSnapshot(ctx, nodeBody("req-p5r-running", nodes[0].NodeExecutionID), PolicyAllow); !errors.Is(err, ErrRetryTargetNotEligible) {
		t.Fatalf("retry Running node err = %v, want ErrRetryTargetNotEligible", err)
	}
	// Failed node is eligible; snapshot copies source config and identity.
	p5AcceptAndFinishDone(t, src, *mustGetNode(t, nodes[0].NodeExecutionID), 7, "run-p5r-0", NodeFailed, 2, "business failure")
	failedKey := nodeBody("req-p5r-failed", nodes[0].NodeExecutionID)
	retryRoot, created, err := creator.CreateRootWithSnapshot(ctx, failedKey, PolicyAllow)
	if err != nil || !created || retryRoot.RetryKind != RetryKindNode || retryRoot.ExpectedNodeCount != 1 {
		t.Fatalf("retry Failed node = (%+v, %v, %v)", retryRoot, created, err)
	}
	retryNodes, _ := repo.ListByRoot(ctx, retryRoot.RootExecutionID)
	if len(retryNodes) != 1 || retryNodes[0].NodePath != nodes[0].NodePath ||
		retryNodes[0].NodeRetrySeq != nodes[0].NodeRetrySeq+1 ||
		retryNodes[0].RetryOfNodeExecutionID != nodes[0].NodeExecutionID {
		t.Fatalf("retry nodes = %+v", retryNodes)
	}
	srcSnap, _ := NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, src.RootExecutionID)
	retrySnap, _ := NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, retryRoot.RootExecutionID)
	if srcSnap == nil || retrySnap == nil || retrySnap.SourceSnapshotID != srcSnap.SnapshotID ||
		retrySnap.SnapshotID == srcSnap.SnapshotID || !bytes.Equal(retrySnap.ConfigJSON, srcSnap.ConfigJSON) {
		t.Fatalf("retry snapshot copied incorrectly: src=%+v retry=%+v", srcSnap, retrySnap)
	}
	// Same RequestID + same digest -> idempotent existing root.
	again, createdAgain, err := creator.CreateRootWithSnapshot(ctx, failedKey, PolicyAllow)
	if err != nil || createdAgain || again.RootExecutionID != retryRoot.RootExecutionID {
		t.Fatalf("same request id retry = (%+v, %v, %v)", again, createdAgain, err)
	}
	// Same RequestID + different digest (whole-tree retry) -> conflict.
	rootRetryBody := fmt.Sprintf(`{"task_id":"100","request_id":"req-p5r-failed","retry_of_root_execution_id":"%s"}`, src.RootExecutionID)
	if _, _, err := creator.CreateRootWithSnapshot(ctx, p5RetryKey(t, TriggerRetry, rootRetryBody), PolicyAllow); !errors.Is(err, ErrIdempotencyKeyConflict) {
		t.Fatalf("same request id different digest err = %v, want ErrIdempotencyKeyConflict", err)
	}
	// Concurrent same RequestID/digest: exactly one created root, all callers see it.
	concKey := nodeBody("req-p5r-concurrent", nodes[0].NodeExecutionID)
	const workers = 4
	results := make([]*RootExecution, workers)
	createdFlags := make([]bool, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			root, c, e := creator.CreateRootWithSnapshot(ctx, concKey, PolicyAllow)
			results[idx], createdFlags[idx], errs[idx] = root, c, e
		}(i)
	}
	wg.Wait()
	createdN := 0
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("concurrent retry[%d] error = %v", i, errs[i])
		}
		if results[i] == nil || results[i].RootExecutionID != results[0].RootExecutionID {
			t.Fatalf("concurrent retry roots mismatch: %+v vs %+v", results[i], results[0])
		}
		if createdFlags[i] {
			createdN++
		}
	}
	if createdN != 1 {
		t.Fatalf("concurrent created = %d, want 1", createdN)
	}

	// Canceled node is eligible.
	ok, err := NewMySQLRootExecutionRepo().RequestRootCancel(ctx, src.RootExecutionID, "cancel source")
	if err != nil || !ok {
		t.Fatalf("RequestRootCancel() = (%v, %v)", ok, err)
	}
	if _, _, err := AggregateRoot(ctx, src.RootExecutionID); err != nil {
		t.Fatalf("AggregateRoot(canceled) error = %v", err)
	}
	canceledNode := *mustGetNode(t, nodes[1].NodeExecutionID)
	if canceledNode.Status != NodeCanceled {
		t.Fatalf("node1 after cancel = %+v, want Canceled", canceledNode)
	}
	if _, created, err := creator.CreateRootWithSnapshot(ctx, nodeBody("req-p5r-canceled", canceledNode.NodeExecutionID), PolicyAllow); err != nil || !created {
		t.Fatalf("retry Canceled node = (created=%v, err=%v), want allowed", created, err)
	}

	// Unknown node is eligible (design 8.6 default eligibility).
	unknownRoot, unknownNodes := p5CreateRoot(t, "req-p5r-unknown-src", PolicyAllow)
	p5DispatchAll(t, unknownRoot, unknownNodes, 7)
	if _, err := repo.AcceptNode(ctx, batch4AcceptReq(unknownRoot, *mustGetNode(t, unknownNodes[0].NodeExecutionID), 7, "worker-1", "run-p5r-u0")); err != nil {
		t.Fatalf("AcceptNode(unknown) error = %v", err)
	}
	if _, err := repo.MarkExpiredLeases(ctx, time.Now().Add(24*time.Hour).UnixMilli()); err != nil {
		t.Fatalf("MarkExpiredLeases() error = %v", err)
	}
	unknownNode := *mustGetNode(t, unknownNodes[0].NodeExecutionID)
	if unknownNode.Status != NodeUnknown {
		t.Fatalf("node = %+v, want Unknown", unknownNode)
	}
	unknownKey := p5RetryKey(t, TriggerRetry, fmt.Sprintf(
		`{"task_id":"100","request_id":"req-p5r-unknown-retry","retry_of_root_execution_id":"%s","retry_of_node_execution_id":"%s"}`,
		unknownRoot.RootExecutionID, unknownNode.NodeExecutionID))
	if _, created, err := creator.CreateRootWithSnapshot(ctx, unknownKey, PolicyAllow); err != nil || !created {
		t.Fatalf("retry Unknown node = (created=%v, err=%v), want allowed by design 8.6", created, err)
	}

	// Succeeded node remains rejected.
	p5AcceptAndFinish(t, unknownRoot, *mustGetNode(t, unknownNodes[1].NodeExecutionID), 7, "run-p5r-succ", NodeSucceeded, 0, "")
	if _, _, err := creator.CreateRootWithSnapshot(ctx, p5RetryKey(t, TriggerRetry, fmt.Sprintf(
		`{"task_id":"100","request_id":"req-p5r-succeeded","retry_of_root_execution_id":"%s","retry_of_node_execution_id":"%s"}`,
		unknownRoot.RootExecutionID, unknownNodes[1].NodeExecutionID)), PolicyAllow); !errors.Is(err, ErrRetryTargetNotEligible) {
		t.Fatalf("retry Succeeded node err = %v, want ErrRetryTargetNotEligible", err)
	}
}

func runP5ReviewOldAttemptAndOldTokenCannotOverwriteNewAttempt(t *testing.T) {
	ctx := context.Background()
	repo := NewMySQLNodeExecutionRepo()
	root, nodes := p5CreateRoot(t, "req-p5r-old-attempt", PolicyAllow)
	p5DispatchAll(t, root, nodes, 7)
	// Redispatch same node: attempt 1 -> 2, still current owner token 7.
	ok, err := repo.RedispatchNode(ctx, nodes[0].NodeExecutionID, 7, "")
	if err != nil || !ok {
		t.Fatalf("RedispatchNode() = (%v, %v)", ok, err)
	}
	dispatched := mustGetNode(t, nodes[0].NodeExecutionID)
	if dispatched.Status != NodeDispatched || dispatched.DispatchAttempt != 2 {
		t.Fatalf("redispatched node = %+v, want Dispatched attempt 2", dispatched)
	}
	// New attempt accepted by new Worker.
	decision, err := repo.AcceptNode(ctx, batch4AcceptReq(root, *dispatched, 7, "worker-new", "run-new-attempt"))
	if err != nil || decision.Action != AcceptExecute {
		t.Fatalf("AcceptNode(new attempt) = (%+v, %v)", decision, err)
	}
	// Old attempt/old worker run id cannot finish.
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: dispatched.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-new", WorkerRunID: "run-old-attempt", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "old attempt",
	}); err != nil || ok {
		t.Fatalf("FinishNode(old attempt run id) = (%v, %v), want rejected", ok, err)
	}
	// Old fencing token cannot update current node.
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: dispatched.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-new", WorkerRunID: "run-new-attempt", ExecutionToken: 6,
		Status: NodeFailed, ResultCode: 9, ResultSummary: "old token",
	}); err != nil || ok {
		t.Fatalf("FinishNode(old token) = (%v, %v), want rejected", ok, err)
	}
	still := mustGetNode(t, dispatched.NodeExecutionID)
	if still.Status != NodeRunning || still.ExecutionToken != 7 {
		t.Fatalf("node overwritten by stale attempt/token: %+v", still)
	}
	// Old token cannot dispatch/redispatch another node.
	if ok, err := repo.RedispatchNode(ctx, nodes[1].NodeExecutionID, 6, ""); !errors.Is(err, ErrStaleFencingToken) && (err == nil || ok) {
		t.Fatalf("RedispatchNode(old token) = (%v, %v), want stale rejection", ok, err)
	}
	// Current identity result completes normally.
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: dispatched.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-new", WorkerRunID: "run-new-attempt", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "new attempt",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(current attempt) = (%v, %v)", ok, err)
	}
	done := mustGetNode(t, dispatched.NodeExecutionID)
	if done.Status != NodeSucceeded || done.DispatchAttempt != 2 {
		t.Fatalf("node = %+v, want Succeeded attempt 2", done)
	}
}

func mustGetNode(t *testing.T, nodeID string) *NodeExecution {
	t.Helper()
	n, err := NewMySQLNodeExecutionRepo().Get(context.Background(), nodeID)
	if err != nil {
		t.Fatalf("NodeExecutionRepo.Get(%s) error = %v", nodeID, err)
	}
	return n
}

func p5AcceptAndFinishDone(t *testing.T, root *RootExecution, node NodeExecution, token uint64, runID string, status NodeStatus, code int, errMsg string) {
	t.Helper()
	ctx := context.Background()
	repo := NewMySQLNodeExecutionRepo()
	ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID,
		RootExecutionID: root.RootExecutionID,
		WorkerID:        "worker-1",
		WorkerRunID:     runID,
		ExecutionToken:  token,
		Status:          status,
		ResultCode:      code,
		ResultSummary:   "p5-review",
		LastError:       errMsg,
	})
	if err != nil || !ok {
		t.Fatalf("FinishNode(%s) = (%v, %v)", node.NodeExecutionID, ok, err)
	}
}
