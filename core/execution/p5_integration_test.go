package execution

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func p5CreateRoot(t *testing.T, requestID string, policy ConcurrencyPolicy) (*RootExecution, []NodeExecution) {
	t.Helper()
	ctx := context.Background()
	key := manualRootKey(t, "100", requestID)
	root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, policy)
	if err != nil || !created {
		t.Fatalf("CreateRootWithSnapshot(%s) = (%+v, %v, %v)", requestID, root, created, err)
	}
	nodes, err := NewMySQLNodeExecutionRepo().ListByRoot(ctx, root.RootExecutionID)
	if err != nil {
		t.Fatalf("ListByRoot(%s) error = %v", requestID, err)
	}
	return root, nodes
}

func p5DispatchAll(t *testing.T, root *RootExecution, nodes []NodeExecution, token uint64) {
	t.Helper()
	for i := range nodes {
		ok, err := NewMySQLNodeExecutionRepo().DispatchNode(context.Background(), nodes[i].NodeExecutionID, token, "owner-a", "worker-1")
		if err != nil || !ok {
			t.Fatalf("DispatchNode(%s) = (%v, %v)", nodes[i].NodeExecutionID, ok, err)
		}
	}
}

func p5AcceptAndFinish(t *testing.T, root *RootExecution, node NodeExecution, token uint64, runID string, status NodeStatus, code int, errMsg string) {
	t.Helper()
	ctx := context.Background()
	repo := NewMySQLNodeExecutionRepo()
	decision, err := repo.AcceptNode(ctx, batch4AcceptReq(root, node, token, "worker-1", runID))
	if err != nil || decision.Action != AcceptExecute {
		t.Fatalf("AcceptNode(%s) = (%+v, %v), want execute", node.NodeExecutionID, decision, err)
	}
	ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID,
		RootExecutionID: root.RootExecutionID,
		WorkerID:        "worker-1",
		WorkerRunID:     runID,
		ExecutionToken:  token,
		Status:          status,
		ResultCode:      code,
		ResultSummary:   "p5-test",
		LastError:       errMsg,
	})
	if err != nil || !ok {
		t.Fatalf("FinishNode(%s, %s) = (%v, %v)", node.NodeExecutionID, status, ok, err)
	}
}

func TestP5AggregateRootAllSuccessAndTerminalImmutability(t *testing.T) {
	ctx := context.Background()
	conn, shard := setupBatch4WorkerBase(t)
	_ = conn
	root, nodes := p5CreateRoot(t, "req-p5-agg-ok", PolicyAllow)
	if len(nodes) != 3 {
		t.Fatalf("nodes = %d, want 3", len(nodes))
	}
	// Dispatch makes root Running before any worker acceptance.
	if _, _, err := AggregateRoot(ctx, root.RootExecutionID); err != nil {
		t.Fatalf("AggregateRoot(initial) error = %v", err)
	}
	p5DispatchAll(t, root, nodes, 7)
	agg, _, err := AggregateRoot(ctx, root.RootExecutionID)
	if err != nil || agg.Status != RootRunning {
		t.Fatalf("AggregateRoot(Running) = (%+v, %v)", agg, err)
	}
	for i, n := range nodes {
		p5AcceptAndFinish(t, root, n, 7, fmt.Sprintf("run-ok-%d", i), NodeSucceeded, 0, "")
	}
	aggS, updated, err := AggregateRoot(ctx, root.RootExecutionID)
	if err != nil || !updated || aggS.Status != RootSucceeded || aggS.FinishedAt == 0 {
		t.Fatalf("AggregateRoot(Succeeded) = (%+v, %v, %v)", aggS, updated, err)
	}
	// Idempotent repeat.
	agg2, updated2, err := AggregateRoot(ctx, root.RootExecutionID)
	if err != nil || updated2 || agg2.Status != RootSucceeded || agg2.FinishedAt != aggS.FinishedAt {
		t.Fatalf("AggregateRoot idempotent = (%+v, %v, %v)", agg2, updated2, err)
	}
	// Late terminal result cannot overwrite a terminal node/root.
	if ok, err := NewMySQLNodeExecutionRepo().FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: nodes[0].NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-ok-0", ExecutionToken: 7,
		Status: NodeFailed, ResultCode: 1, ResultSummary: "late",
	}); err != nil || ok {
		t.Fatalf("late FinishNode = (%v, %v), want (false, nil)", ok, err)
	}
	agg3, updated3, err := AggregateRoot(ctx, root.RootExecutionID)
	if err != nil || updated3 || agg3.Status != RootSucceeded {
		t.Fatalf("late aggregate = (%+v, %v, %v)", agg3, updated3, err)
	}
	if got := countRows(t, conn, "SELECT COUNT(*) FROM crocodile_task_execution WHERE root_execution_id = ? AND status = ?",
		root.RootExecutionID, string(RootSucceeded)); got != 1 {
		t.Fatalf("root terminal row count = %d, want 1", got)
	}
	if shard != root.ShardID {
		t.Fatalf("shard mismatch: %d != %d", shard, root.ShardID)
	}
}

func TestP5AggregateRootUnknownFailureAndCancel(t *testing.T) {
	ctx := context.Background()
	setupBatch4WorkerBase(t)
	repo := NewMySQLNodeExecutionRepo()

	// --- Unknown: accepted Running node lease expires -> NodeUnknown -> RootUnknown,
	// then converges to Succeeded once the node result is confirmed. ---
	rootU, nodesU := p5CreateRoot(t, "req-p5-agg-unknown", PolicyAllow)
	p5DispatchAll(t, rootU, nodesU, 7)
	decision, err := repo.AcceptNode(ctx, batch4AcceptReq(rootU, nodesU[0], 7, "worker-1", "run-u0"))
	if err != nil || decision.Action != AcceptExecute {
		t.Fatalf("AcceptNode(unknown) = (%+v, %v)", decision, err)
	}
	// Set lease in the past by directly updating via Accept with tiny lease? Use MarkExpiredLeases
	// with a far-future timestamp: only Running nodes with lease_expire_at < nowMs are marked.
	if _, err := repo.MarkExpiredLeases(ctx, time.Now().Add(24*time.Hour).UnixMilli()); err != nil {
		t.Fatalf("MarkExpiredLeases() error = %v", err)
	}
	aggU, _, err := AggregateRoot(ctx, rootU.RootExecutionID)
	if err != nil || aggU.Status != RootUnknown {
		t.Fatalf("AggregateRoot(Unknown) = (%+v, %v)", aggU, err)
	}
	// Unknown never redispatches; query/confirmed result converges.
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: nodesU[0].NodeExecutionID, RootExecutionID: rootU.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-u0", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "late confirmed",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(Unknown->Succeeded) = (%v, %v)", ok, err)
	}
	// 未知已确认后 Root 回到 Running（其余节点仍 Dispatched），才允许继续接受。
	aggBack, _, err := AggregateRoot(ctx, rootU.RootExecutionID)
	if err != nil || aggBack.Status != RootRunning {
		t.Fatalf("AggregateRoot(Unknown resolved back to Running) = (%+v, %v)", aggBack, err)
	}
	for i := 1; i < len(nodesU); i++ {
		p5AcceptAndFinish(t, rootU, nodesU[i], 7, fmt.Sprintf("run-u%d", i), NodeSucceeded, 0, "")
	}
	aggU2, _, err := AggregateRoot(ctx, rootU.RootExecutionID)
	if err != nil || aggU2.Status != RootSucceeded {
		t.Fatalf("AggregateRoot(Unknown converged) = (%+v, %v)", aggU2, err)
	}

	// --- Partial failure: failed node cancels unfinished siblings; Root Failed. ---
	rootF, nodesF := p5CreateRoot(t, "req-p5-agg-fail", PolicyAllow)
	p5DispatchAll(t, rootF, nodesF, 7)
	p5AcceptAndFinish(t, rootF, nodesF[0], 7, "run-f0", NodeFailed, 2, "boom")
	// Siblings still Running; root must not yet silently become Failed with unconfirmed siblings.
	if _, err := repo.AcceptNode(ctx, batch4AcceptReq(rootF, nodesF[1], 7, "worker-1", "run-f1")); err != nil {
		t.Fatalf("AcceptNode(f1) error = %v", err)
	}
	if _, err := repo.AcceptNode(ctx, batch4AcceptReq(rootF, nodesF[2], 7, "worker-1", "run-f2")); err != nil {
		t.Fatalf("AcceptNode(f2) error = %v", err)
	}
	aggRun, _, err := AggregateRoot(ctx, rootF.RootExecutionID)
	if err != nil || aggRun.Status != RootRunning {
		t.Fatalf("AggregateRoot(before sibling cancel) = (%+v, %v)", aggRun, err)
	}
	needCancel, err := CancelUnfinishedForFailure(ctx, rootF.RootExecutionID, "sibling_failed")
	if err != nil || len(needCancel) != 2 {
		t.Fatalf("CancelUnfinishedForFailure() = (%d, %v), want 2 running nodes", len(needCancel), err)
	}
	for i := 1; i < 3; i++ {
		if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
			NodeExecutionID: nodesF[i].NodeExecutionID, RootExecutionID: rootF.RootExecutionID,
			WorkerID: "worker-1", WorkerRunID: fmt.Sprintf("run-f%d", i), ExecutionToken: 7,
			Status: NodeCanceled, ResultCode: -1, ResultSummary: "canceled",
		}); err != nil || !ok {
			t.Fatalf("FinishNode(canceled %d) = (%v, %v)", i, ok, err)
		}
	}
	aggF, _, err := AggregateRoot(ctx, rootF.RootExecutionID)
	if err != nil || aggF.Status != RootFailed || aggF.ResultCode != 2 {
		t.Fatalf("AggregateRoot(Failed) = (%+v, %v)", aggF, err)
	}

	// --- Pending Root cancel: unaccepted nodes canceled in same transaction. ---
	rootC, nodesC := p5CreateRoot(t, "req-p5-agg-cancel", PolicyAllow)
	p5DispatchAll(t, rootC, nodesC, 7)
	ok, err := NewMySQLRootExecutionRepo().RequestRootCancel(ctx, rootC.RootExecutionID, "user cancel")
	if err != nil || !ok {
		t.Fatalf("RequestRootCancel(pending) = (%v, %v)", ok, err)
	}
	aggC, _, err := AggregateRoot(ctx, rootC.RootExecutionID)
	if err != nil || aggC.Status != RootCanceled || !aggC.CancelRequested {
		t.Fatalf("AggregateRoot(Canceled) = (%+v, %v)", aggC, err)
	}
	for i := range nodesC {
		n, _ := repo.Get(ctx, nodesC[i].NodeExecutionID)
		if n.Status != NodeCanceled {
			t.Fatalf("node %d status = %s, want Canceled", i, n.Status)
		}
	}
}

func p5RetryKey(t *testing.T, trigger TriggerType, body string) RootKey {
	t.Helper()
	req, err := ParseAPIRequestRaw([]byte(body), trigger)
	if err != nil {
		t.Fatalf("ParseAPIRequestRaw(%s) error = %v", body, err)
	}
	key, err := BuildAPIRequestKey(req)
	if err != nil {
		t.Fatalf("BuildAPIRequestKey(%s) error = %v", body, err)
	}
	return key
}

func TestP5NodeRetryRootRetryCompensateCreationAndIdempotency(t *testing.T) {
	ctx := context.Background()
	setupBatch4WorkerBase(t)
	creator := NewRootCreator()
	repo := NewMySQLNodeExecutionRepo()

	src, nodes := p5CreateRoot(t, "req-p5-src", PolicyAllow)
	p5DispatchAll(t, src, nodes, 7)
	p5AcceptAndFinish(t, src, nodes[0], 7, "run-src0", NodeFailed, 1, "business failure")
	p5AcceptAndFinish(t, src, nodes[1], 7, "run-src1", NodeSucceeded, 0, "")
	p5AcceptAndFinish(t, src, nodes[2], 7, "run-src2", NodeSucceeded, 0, "")
	aggSrc, _, err := AggregateRoot(ctx, src.RootExecutionID)
	if err != nil || aggSrc.Status != RootFailed {
		t.Fatalf("source root aggregate = (%+v, %v)", aggSrc, err)
	}
	srcSnap, err := NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, src.RootExecutionID)
	if err != nil {
		t.Fatalf("GetByRootID(source) error = %v", err)
	}

	// --- Node retry: new isolated Root with exactly one node, node_retry_seq+1. ---
	nodeBody := fmt.Sprintf(`{"task_id":"100","request_id":"req-p5-retry-node","retry_of_root_execution_id":"%s","retry_of_node_execution_id":"%s"}`,
		src.RootExecutionID, nodes[0].NodeExecutionID)
	nodeKey := p5RetryKey(t, TriggerRetry, nodeBody)
	retryRoot, created, err := creator.CreateRootWithSnapshot(ctx, nodeKey, PolicyAllow)
	if err != nil || !created {
		t.Fatalf("node retry create = (%+v, %v, %v)", retryRoot, created, err)
	}
	if retryRoot.Trigger != TriggerRetry || retryRoot.RetryKind != RetryKindNode ||
		retryRoot.RetryOfRootID != src.RootExecutionID || retryRoot.RetryOfNodeExecutionID != nodes[0].NodeExecutionID ||
		retryRoot.ShardID != src.ShardID || retryRoot.ExpectedNodeCount != 1 {
		t.Fatalf("node retry root = %+v", retryRoot)
	}
	retryNodes, err := repo.ListByRoot(ctx, retryRoot.RootExecutionID)
	if err != nil || len(retryNodes) != 1 {
		t.Fatalf("node retry nodes = (%d, %v)", len(retryNodes), err)
	}
	rn := retryNodes[0]
	if rn.NodePath != nodes[0].NodePath || rn.NodeRetrySeq != nodes[0].NodeRetrySeq+1 ||
		rn.RetryOfNodeExecutionID != nodes[0].NodeExecutionID || rn.NodeExecutionID == nodes[0].NodeExecutionID ||
		rn.ShardID != retryRoot.ShardID || rn.SnapshotID != retryRoot.SnapshotID {
		t.Fatalf("node retry node = %+v", rn)
	}
	retrySnap, err := NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, retryRoot.RootExecutionID)
	if err != nil || retrySnap.SourceSnapshotID != srcSnap.SnapshotID {
		t.Fatalf("node retry snapshot = (%+v, %v)", retrySnap, err)
	}
	// Same RequestID -> same Root, no duplicate.
	again, createdAgain, err := creator.CreateRootWithSnapshot(ctx, nodeKey, PolicyAllow)
	if err != nil || createdAgain || again.RootExecutionID != retryRoot.RootExecutionID {
		t.Fatalf("idempotent node retry = (%+v, %v, %v)", again, createdAgain, err)
	}
	// Different RequestID -> distinct Root.
	otherBody := fmt.Sprintf(`{"task_id":"100","request_id":"req-p5-retry-node-2","retry_of_root_execution_id":"%s","retry_of_node_execution_id":"%s"}`,
		src.RootExecutionID, nodes[0].NodeExecutionID)
	otherRoot, createdOther, err := creator.CreateRootWithSnapshot(ctx, p5RetryKey(t, TriggerRetry, otherBody), PolicyAllow)
	if err != nil || !createdOther || otherRoot.RootExecutionID == retryRoot.RootExecutionID {
		t.Fatalf("different request retry = (%+v, %v, %v)", otherRoot, createdOther, err)
	}
	// Retry of a Succeeded node is rejected (Succeeded never re-executes by default).
	okNodeBody := fmt.Sprintf(`{"task_id":"100","request_id":"req-p5-retry-succ","retry_of_root_execution_id":"%s","retry_of_node_execution_id":"%s"}`,
		src.RootExecutionID, nodes[1].NodeExecutionID)
	if _, _, err := creator.CreateRootWithSnapshot(ctx, p5RetryKey(t, TriggerRetry, okNodeBody), PolicyAllow); !errors.Is(err, ErrRetryTargetNotEligible) {
		t.Fatalf("retry succeeded node err = %v, want ErrRetryTargetNotEligible", err)
	}

	// --- Whole-tree Retry: copies full snapshot nodes preserving node_retry_seq. ---
	rootBody := fmt.Sprintf(`{"task_id":"100","request_id":"req-p5-retry-root","retry_of_root_execution_id":"%s"}`, src.RootExecutionID)
	rootRetry, created, err := creator.CreateRootWithSnapshot(ctx, p5RetryKey(t, TriggerRetry, rootBody), PolicyAllow)
	if err != nil || !created {
		t.Fatalf("root retry create = (%+v, %v, %v)", rootRetry, created, err)
	}
	if rootRetry.RetryKind != RetryKindRoot || rootRetry.RetryOfRootID != src.RootExecutionID ||
		rootRetry.RetryOfNodeExecutionID != "" || rootRetry.ExpectedNodeCount != 3 {
		t.Fatalf("root retry root = %+v", rootRetry)
	}
	rrNodes, err := repo.ListByRoot(ctx, rootRetry.RootExecutionID)
	if err != nil || len(rrNodes) != 3 {
		t.Fatalf("root retry nodes = (%d, %v)", len(rrNodes), err)
	}
	origByPath := map[string]NodeExecution{}
	for _, n := range nodes {
		origByPath[n.NodePath] = n
	}
	for _, n := range rrNodes {
		if n.RetryOfNodeExecutionID != "" || n.NodeRetrySeq != origByPath[n.NodePath].NodeRetrySeq {
			t.Fatalf("root retry node = %+v, want seq preserved and no node retry link", n)
		}
	}
	rrSnap, err := NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, rootRetry.RootExecutionID)
	if err != nil || rrSnap.SourceSnapshotID != srcSnap.SnapshotID {
		t.Fatalf("root retry snapshot = (%+v, %v)", rrSnap, err)
	}

	// --- Compensate: new Root linked to source; new snapshot from current task definition. ---
	compBody := fmt.Sprintf(`{"task_id":"100","request_id":"req-p5-comp","compensate_of_root_execution_id":"%s","compensate_params":{"k":"v"}}`, src.RootExecutionID)
	compKey := p5RetryKey(t, TriggerCompensate, compBody)
	compRoot, created, err := creator.CreateRootWithSnapshot(ctx, compKey, PolicyAllow)
	if err != nil || !created {
		t.Fatalf("compensate create = (%+v, %v, %v)", compRoot, created, err)
	}
	if compRoot.Trigger != TriggerCompensate || compRoot.CompensateOfRootID != src.RootExecutionID ||
		compRoot.RetryKind != RetryKindNone || compRoot.RetryOfRootID != "" || compRoot.RetryOfNodeExecutionID != "" ||
		compRoot.ExpectedNodeCount != 3 || compRoot.ShardID != src.ShardID {
		t.Fatalf("compensate root = %+v", compRoot)
	}
	compNodes, err := repo.ListByRoot(ctx, compRoot.RootExecutionID)
	if err != nil || len(compNodes) != 3 {
		t.Fatalf("compensate nodes = (%d, %v)", len(compNodes), err)
	}
	compSnap, err := NewMySQLExecutionSnapshotRepo().GetByRootID(ctx, compRoot.RootExecutionID)
	if err != nil || compSnap.SnapshotID == srcSnap.SnapshotID || compSnap.SourceSnapshotID != "" {
		t.Fatalf("compensate snapshot = (%+v, %v)", compSnap, err)
	}
	// Same RequestID repeated -> idempotent same Root.
	againComp, created, err := creator.CreateRootWithSnapshot(ctx, compKey, PolicyAllow)
	if err != nil || created || againComp.RootExecutionID != compRoot.RootExecutionID {
		t.Fatalf("idempotent compensate = (%+v, %v, %v)", againComp, created, err)
	}
	// P5 最终复核：Node Retry 全状态资格、Snapshot 一致性、摘要冲突与并发幂等。
	runP5ReviewNodeRetryEligibilityAndIdempotency(t)
}

func TestP5QueuePromotionAndUncertainIsolation(t *testing.T) {
	ctx := context.Background()
	setupBatch4WorkerBase(t)
	repo := NewMySQLNodeExecutionRepo()

	// Root1 stays Pending and blocks the task. Root2 (same task) queues.
	root1, nodes1 := p5CreateRoot(t, "req-p5-q1", PolicySkip)
	root2, created2, err := NewRootCreator().CreateRootWithSnapshot(ctx,
		p5RetryKey(t, TriggerManual, `{"task_id":"100","request_id":"req-p5-q2"}`), PolicyQueue)
	if err != nil || !created2 || root2.Status != RootQueued || root2.ExpectedNodeCount != 0 {
		t.Fatalf("queued root = (%+v, %v, %v)", root2, created2, err)
	}
	queuedNodes, _ := repo.ListByRoot(ctx, root2.RootExecutionID)
	if len(queuedNodes) != 0 {
		t.Fatalf("queued root nodes = %d, want 0", len(queuedNodes))
	}
	// Not head / active blocker exists -> no promotion.
	if promoted, err := PromoteQueuedRoot(ctx, root2.RootExecutionID); err != nil || promoted {
		t.Fatalf("PromoteQueuedRoot(blocked) = (%v, %v), want (false, nil)", promoted, err)
	}
	// Finish root1 successfully.
	p5DispatchAll(t, root1, nodes1, 7)
	for i, n := range nodes1 {
		p5AcceptAndFinish(t, root1, n, 7, fmt.Sprintf("run-q1-%d", i), NodeSucceeded, 0, "")
	}
	if agg, _, err := AggregateRoot(ctx, root1.RootExecutionID); err != nil || agg.Status != RootSucceeded {
		t.Fatalf("AggregateRoot(root1) = (%+v, %v)", agg, err)
	}
	promoted, err := PromoteQueuedRoot(ctx, root2.RootExecutionID)
	if err != nil || !promoted {
		t.Fatalf("PromoteQueuedRoot(head) = (%v, %v), want (true, nil)", promoted, err)
	}
	promotedRoot, _ := NewMySQLRootExecutionRepo().Get(ctx, root2.RootExecutionID)
	if promotedRoot.Status != RootPending || promotedRoot.ExpectedNodeCount != 3 {
		t.Fatalf("promoted root = %+v", promotedRoot)
	}
	expanded, err := repo.ListByRoot(ctx, root2.RootExecutionID)
	if err != nil || len(expanded) != 3 {
		t.Fatalf("promoted nodes = (%d, %v)", len(expanded), err)
	}
	for _, n := range expanded {
		if n.ShardID != promotedRoot.ShardID || n.Status != NodePending {
			t.Fatalf("promoted node = %+v", n)
		}
	}
	if promoted, err := PromoteQueuedRoot(ctx, root2.RootExecutionID); err != nil || promoted {
		t.Fatalf("PromoteQueuedRoot(repeat) = (%v, %v), want (false, nil)", promoted, err)
	}

	// --- dispatch_uncertain exact attempt/token semantics ---
	rootU, nodesU := p5CreateRoot(t, "req-p5-uncertain", PolicyAllow)
	ok, err := repo.DispatchNode(ctx, nodesU[0].NodeExecutionID, 7, "owner-a", "worker-1")
	if err != nil || !ok {
		t.Fatalf("DispatchNode(uncertain) = (%v, %v)", ok, err)
	}
	dispatched, _ := repo.Get(ctx, nodesU[0].NodeExecutionID)
	if _, err := MarkDispatchUncertain(ctx, dispatched.NodeExecutionID, rootU.RootExecutionID, 6, dispatched.DispatchAttempt, "timeout"); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("MarkDispatchUncertain(stale token) err = %v, want ErrStaleFencingToken", err)
	}
	marked, err := MarkDispatchUncertain(ctx, dispatched.NodeExecutionID, rootU.RootExecutionID, 7, dispatched.DispatchAttempt, "rpc timeout")
	if err != nil || !marked {
		t.Fatalf("MarkDispatchUncertain() = (%v, %v), want (true, nil)", marked, err)
	}
	got, _ := repo.Get(ctx, dispatched.NodeExecutionID)
	if got.Status != NodeDispatched || !got.DispatchUncertain || got.DispatchAttempt != dispatched.DispatchAttempt {
		t.Fatalf("uncertain node = %+v", got)
	}
	// Wrong attempt must not mark or overwrite.
	if marked, err := MarkDispatchUncertain(ctx, dispatched.NodeExecutionID, rootU.RootExecutionID, 7, dispatched.DispatchAttempt+1, "old attempt"); err != nil || marked {
		t.Fatalf("MarkDispatchUncertain(wrong attempt) = (%v, %v), want (false, nil)", marked, err)
	}
	// Worker accepts -> Running; later uncertain marker must not overwrite Running.
	decision, err := repo.AcceptNode(ctx, batch4AcceptReq(rootU, *dispatched, 7, "worker-1", "run-uncertain"))
	if err != nil || decision.Action != AcceptExecute {
		t.Fatalf("AcceptNode(after uncertain) = (%+v, %v)", decision, err)
	}
	if marked, err := MarkDispatchUncertain(ctx, dispatched.NodeExecutionID, rootU.RootExecutionID, 7, dispatched.DispatchAttempt, "late timeout"); err != nil || marked {
		t.Fatalf("MarkDispatchUncertain(Running) = (%v, %v), want (false, nil)", marked, err)
	}
	got, _ = repo.Get(ctx, dispatched.NodeExecutionID)
	if got.Status != NodeRunning {
		t.Fatalf("Running overwritten by late uncertainty: %+v", got)
	}

	// --- Root cancel gates dispatch on Pending node ---
	rootC, nodesC := p5CreateRoot(t, "req-p5-cancel-gate", PolicyAllow)
	if ok, err := NewMySQLRootExecutionRepo().RequestRootCancel(ctx, rootC.RootExecutionID, "cancel"); err != nil || !ok {
		t.Fatalf("RequestRootCancel(gate) = (%v, %v)", ok, err)
	}
	if ok, err := repo.DispatchNode(ctx, nodesC[0].NodeExecutionID, 7, "owner-a", "worker-1"); err == nil && ok {
		t.Fatalf("DispatchNode after cancel succeeded, want rejected")
	}

	// --- Active roots listed for recovery, terminal roots excluded ---
	ids, err := ListNonTerminalRootIDsByShard(ctx, -1)
	if err != nil {
		t.Fatalf("ListNonTerminalRootIDsByShard() error = %v", err)
	}
	foundRunning := false
	for _, id := range ids {
		if id == rootU.RootExecutionID {
			foundRunning = true
		}
		if id == root1.RootExecutionID {
			t.Fatalf("terminal root1 %s must not be listed for reconcile", root1.RootExecutionID)
		}
	}
	if !foundRunning {
		t.Fatalf("active root %s not listed for recovery: %v", rootU.RootExecutionID, ids)
	}
	// P5 最终复核：旧 attempt/旧 token 不得覆盖新 attempt。
	runP5ReviewOldAttemptAndOldTokenCannotOverwriteNewAttempt(t)
}

