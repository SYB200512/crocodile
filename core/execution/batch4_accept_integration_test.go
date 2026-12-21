package execution

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func setupBatch4DispatchedNode(t *testing.T, requestID string, token uint64) (*RootExecution, []NodeExecution, NodeExecution) {
	t.Helper()
	_, root, nodes := setupBatch3Root(t, requestID)
	activateFence(t, root.ShardID, token, "owner-a", "inst-a")
	ok, err := NewMySQLNodeExecutionRepo().DispatchNode(context.Background(), nodes[0].NodeExecutionID, token, "owner-a", "worker-1")
	if err != nil || !ok {
		t.Fatalf("DispatchNode() = (%v, %v), want (true, nil)", ok, err)
	}
	dispatched, err := NewMySQLNodeExecutionRepo().Get(context.Background(), nodes[0].NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(dispatched) error = %v", err)
	}
	return root, nodes, *dispatched
}

func batch4AcceptReq(root *RootExecution, node NodeExecution, token uint64, workerID, runID string) NodeAcceptRequest {
	return NodeAcceptRequest{
		RootExecutionID: root.RootExecutionID,
		NodeExecutionID: node.NodeExecutionID,
		NodePath:        node.NodePath,
		SnapshotID:      node.SnapshotID,
		TaskID:          node.TaskID,
		ShardID:         node.ShardID,
		FencingToken:    token,
		DispatchAttempt: node.DispatchAttempt + 1,
		WorkerID:        workerID,
		WorkerRunID:     runID,
		LeaseTTL:        30 * time.Second,
	}
}

func TestBatch4AcceptDispatchedNodeSucceedsAfterCommit(t *testing.T) {
	ctx := context.Background()
	root, _, node := setupBatch4DispatchedNode(t, "req-p4-accept-ok", 5)
	repo := NewMySQLNodeExecutionRepo()

	if err := CheckWritablePrimary(ctx); err != nil {
		t.Fatalf("CheckWritablePrimary() error = %v", err)
	}
	req := batch4AcceptReq(root, node, 5, "worker-1", "run-1")
	before := time.Now().UnixMilli()
	decision, err := repo.AcceptNode(ctx, req)
	if err != nil {
		t.Fatalf("AcceptNode() error = %v", err)
	}
	if decision.Action != AcceptExecute || decision.Status != NodeRunning || decision.Node == nil {
		t.Fatalf("AcceptNode() decision = %+v, want execute/Running", decision)
	}
	got, err := repo.Get(ctx, node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.Status != NodeRunning || got.WorkerID != "worker-1" || got.WorkerRunID != "run-1" ||
		got.ExecutionToken != 5 || got.LeaseExpireAt <= before || got.StartedAt == 0 ||
		got.DispatchUncertain {
		t.Fatalf("node after accept = %+v", got)
	}
	// ResolveAcceptCommit on the exact same identity confirms the committed accept.
	resolved, err := repo.ResolveAcceptCommit(ctx, req)
	if err != nil || resolved.Action != AcceptExecute {
		t.Fatalf("ResolveAcceptCommit() = (%+v, %v), want execute", resolved, err)
	}
	// A different worker_run_id can never be confirmed as accepted.
	wrongReq := req
	wrongReq.WorkerRunID = "run-other"
	resolved, err = repo.ResolveAcceptCommit(ctx, wrongReq)
	if err == nil || resolved.Action != AcceptUnavailable || resolved.Reason != ReasonCommitUncertain {
		t.Fatalf("ResolveAcceptCommit(wrong run) = (%+v, %v), want unavailable/commit_uncertain", resolved, err)
	}
}

func TestBatch4AcceptRejectsStaleFutureAndMissingFence(t *testing.T) {
	ctx := context.Background()
	root, _, node := setupBatch4DispatchedNode(t, "req-p4-token", 5)
	repo := NewMySQLNodeExecutionRepo()

	stale, err := repo.AcceptNode(ctx, batch4AcceptReq(root, node, 4, "worker-1", "run-1"))
	if err != nil {
		t.Fatalf("stale AcceptNode() error = %v", err)
	}
	if stale.Action != AcceptRejectStale || stale.Reason != ReasonStaleFencingToken {
		t.Fatalf("stale decision = %+v, want reject_stale/stale_fencing_token", stale)
	}
	future, err := repo.AcceptNode(ctx, batch4AcceptReq(root, node, 6, "worker-1", "run-1"))
	if err != nil {
		t.Fatalf("future AcceptNode() error = %v", err)
	}
	if future.Action != AcceptRejectNotActive || future.Reason != ReasonTokenNotActive {
		t.Fatalf("future decision = %+v, want reject_not_active/token_not_active", future)
	}
	got, _ := repo.Get(ctx, node.NodeExecutionID)
	if got.Status != NodeDispatched || got.WorkerID != "" || got.WorkerRunID != "" || got.StartedAt != 0 {
		t.Fatalf("node mutated by rejected token accept: %+v", got)
	}

	// Missing fence row fails closed (no state change).
	noFenceConn, otherRoot, otherNodes := setupBatch3Root(t, "req-p4-no-fence")
	otherNode := otherNodes[0]
	if _, err := noFenceConn.ExecContext(ctx,
		`UPDATE crocodile_node_execution SET status = ?, execution_token = ?, dispatched_at = ?, updated_at = ?
		 WHERE node_execution_id = ?`,
		string(NodeDispatched), 9, time.Now().UnixMilli(), time.Now().UnixMilli(), otherNode.NodeExecutionID); err != nil {
		t.Fatalf("prepare dispatched node without fence: %v", err)
	}
	if _, err := noFenceConn.ExecContext(ctx, `DELETE FROM crocodile_shard_fence WHERE shard_id = ?`, otherNode.ShardID); err != nil {
		t.Fatalf("delete fence row: %v", err)
	}
	missing, err := repo.AcceptNode(ctx, batch4AcceptReq(otherRoot, otherNode, 9, "worker-1", "run-1"))
	if err != nil {
		t.Fatalf("missing fence AcceptNode() error = %v", err)
	}
	if missing.Action != AcceptRejectNotActive || missing.Reason != ReasonShardFenceNotInitialized {
		t.Fatalf("missing fence decision = %+v, want not_active/shard_fence_not_initialized", missing)
	}
	gotOther, _ := repo.Get(ctx, otherNode.NodeExecutionID)
	if gotOther.Status != NodeDispatched || gotOther.WorkerID != "" {
		t.Fatalf("node mutated without fence row: %+v", gotOther)
	}
}

func TestBatch4AcceptRejectsRootCanceledAndNonActive(t *testing.T) {
	ctx := context.Background()
	root, _, node := setupBatch4DispatchedNode(t, "req-p4-root-cancel", 5)
	repo := NewMySQLNodeExecutionRepo()
	rootRepo := NewMySQLRootExecutionRepo()

	if ok, err := rootRepo.RequestRootCancel(ctx, root.RootExecutionID, "cancel root"); err != nil || !ok {
		t.Fatalf("RequestRootCancel() = (%v, %v)", ok, err)
	}
	decision, err := repo.AcceptNode(ctx, batch4AcceptReq(root, node, 5, "worker-1", "run-1"))
	if err != nil {
		t.Fatalf("AcceptNode() error = %v", err)
	}
	if decision.Action != AcceptRejectRootCanceled || decision.Reason != ReasonRootCanceled {
		t.Fatalf("canceled root decision = %+v, want reject_root_canceled", decision)
	}
	got, _ := repo.Get(ctx, node.NodeExecutionID)
	if got.Status != NodeDispatched || got.WorkerID != "" {
		t.Fatalf("node mutated after canceled root reject: %+v", got)
	}

	// Root status not Pending/Running is rejected as root_not_active.
	root2, _, node2 := setupBatch4DispatchedNodeNoFence(t, "req-p4-root-inactive", 5)
	if _, err := mustConn(t).ExecContext(ctx,
		`UPDATE crocodile_task_execution SET status = ? WHERE root_execution_id = ?`,
		string(RootSucceeded), root2.RootExecutionID); err != nil {
		t.Fatalf("force root terminal status: %v", err)
	}
	decision2, err := repo.AcceptNode(ctx, batch4AcceptReq(root2, node2, 5, "worker-1", "run-1"))
	if err != nil {
		t.Fatalf("inactive root AcceptNode() error = %v", err)
	}
	if decision2.Action != AcceptRejectRootNotActive || decision2.Reason != ReasonRootNotActive {
		t.Fatalf("inactive root decision = %+v, want reject_root_not_active", decision2)
	}
}

func setupBatch4DispatchedNodeNoFence(t *testing.T, requestID string, token uint64) (*RootExecution, []NodeExecution, NodeExecution) {
	t.Helper()
	ctx := context.Background()
	_, root, nodes := setupBatch3Root(t, requestID)
	activateFence(t, root.ShardID, token, "owner-a", "inst-a")
	ok, err := NewMySQLNodeExecutionRepo().DispatchNode(ctx, nodes[0].NodeExecutionID, token, "owner-a", "worker-1")
	if err != nil || !ok {
		t.Fatalf("DispatchNode() = (%v, %v)", ok, err)
	}
	got, err := NewMySQLNodeExecutionRepo().Get(ctx, nodes[0].NodeExecutionID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	return root, nodes, *got
}

func TestBatch4AcceptNodeStatesAndIdentityChecks(t *testing.T) {
	ctx := context.Background()
	repo := NewMySQLNodeExecutionRepo()

	// Pending node (root Pending, fence active) is rejected as invalid state.
	_, pendingRoot, pendingNodes := setupBatch3Root(t, "req-p4-pending")
	activateFence(t, pendingRoot.ShardID, 5, "owner-a", "inst-a")
	pendingDecision, err := repo.AcceptNode(ctx, batch4AcceptReq(pendingRoot, pendingNodes[0], 5, "worker-1", "run-1"))
	if err != nil || pendingDecision.Action != AcceptRejectInvalidState || pendingDecision.Reason != ReasonNodeNotDispatched {
		t.Fatalf("pending node accept = (%+v, %v), want reject_invalid_state/node_not_dispatched", pendingDecision, err)
	}
	if got, _ := repo.Get(ctx, pendingNodes[0].NodeExecutionID); got.Status != NodePending || got.WorkerID != "" {
		t.Fatalf("pending node mutated: %+v", got)
	}

	// Dispatched node identity mismatches.
	root, _, node := setupBatch4DispatchedNode(t, "req-p4-identity", 5)
	wrongPath := batch4AcceptReq(root, node, 5, "worker-1", "run-1")
	wrongPath.NodePath = node.NodePath + "/x"
	if d, err := repo.AcceptNode(ctx, wrongPath); err != nil || d.Action != AcceptRejectInvalidState || d.Reason != ReasonNodeIdentityMismatch {
		t.Fatalf("wrong node_path accept = (%+v, %v)", d, err)
	}
	wrongSnapshot := batch4AcceptReq(root, node, 5, "worker-1", "run-1")
	wrongSnapshot.SnapshotID = "snap-other"
	if d, err := repo.AcceptNode(ctx, wrongSnapshot); err != nil || d.Action != AcceptRejectInvalidState || d.Reason != ReasonNodeIdentityMismatch {
		t.Fatalf("wrong snapshot accept = (%+v, %v)", d, err)
	}
	wrongTask := batch4AcceptReq(root, node, 5, "worker-1", "run-1")
	wrongTask.TaskID = "200"
	if d, err := repo.AcceptNode(ctx, wrongTask); err != nil || d.Action != AcceptRejectInvalidState || d.Reason != ReasonNodeIdentityMismatch {
		t.Fatalf("wrong task_id accept = (%+v, %v)", d, err)
	}
	wrongRoot := batch4AcceptReq(root, node, 5, "worker-1", "run-1")
	otherKey := manualRootKey(t, "100", "req-p4-identity-other-root")
	otherRoot, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, otherKey, PolicyAllow)
	if err != nil || !created {
		t.Fatalf("create other root = (%+v, %v, %v)", otherRoot, created, err)
	}
	wrongRoot.RootExecutionID = otherRoot.RootExecutionID
	if d, err := repo.AcceptNode(ctx, wrongRoot); err != nil || d.Action != AcceptRejectInvalidState || d.Reason != ReasonNodeIdentityMismatch {
		t.Fatalf("wrong root_execution_id accept = (%+v, %v)", d, err)
	}
	// Shard mismatch: activate another shard's fence with the same token and
	// use that shard id; the root shard check must reject.
	otherShard := (root.ShardID + 1) % 256
	activateFence(t, otherShard, 5, "owner-a", "inst-a")
	wrongShard := batch4AcceptReq(root, node, 5, "worker-1", "run-1")
	wrongShard.ShardID = otherShard
	if d, err := repo.AcceptNode(ctx, wrongShard); err != nil || d.Action != AcceptRejectInvalidState || d.Reason != ReasonShardMismatch {
		t.Fatalf("wrong shard accept = (%+v, %v)", d, err)
	}
	// Node bound to another worker rejects with worker_identity_mismatch.
	if _, err := mustConn(t).ExecContext(ctx,
		`UPDATE crocodile_node_execution SET worker_id = ? WHERE node_execution_id = ?`,
		"worker-bound-other", node.NodeExecutionID); err != nil {
		t.Fatalf("prebind worker: %v", err)
	}
	workerMismatch, err := repo.AcceptNode(ctx, batch4AcceptReq(root, node, 5, "worker-1", "run-1"))
	if err != nil || workerMismatch.Action != AcceptRejectInvalidState || workerMismatch.Reason != ReasonWorkerIdentityMismatch {
		t.Fatalf("worker identity mismatch accept = (%+v, %v)", workerMismatch, err)
	}
	if got, _ := repo.Get(ctx, node.NodeExecutionID); got.Status != NodeDispatched || got.WorkerID != "worker-bound-other" {
		t.Fatalf("node mutated by identity rejects: %+v", got)
	}

	// Restore a clean dispatched node for running/terminal state checks.
	root2, _, node2 := setupBatch4DispatchedNode(t, "req-p4-states", 5)
	req2 := batch4AcceptReq(root2, node2, 5, "worker-1", "run-1")
	if d, err := repo.AcceptNode(ctx, req2); err != nil || d.Action != AcceptExecute {
		t.Fatalf("accept for states = (%+v, %v)", d, err)
	}
	// Same worker duplicate while lease valid -> already_running, no mutation.
	dup, err := repo.AcceptNode(ctx, req2)
	if err != nil || dup.Action != AcceptAlreadyRunning || dup.Status != NodeRunning {
		t.Fatalf("duplicate accept = (%+v, %v), want already_running", dup, err)
	}
	// Different worker while Running -> worker_identity_mismatch (no takeover).
	otherWorker := req2
	otherWorker.WorkerID = "worker-2"
	otherWorker.WorkerRunID = "run-2"
	if d, err := repo.AcceptNode(ctx, otherWorker); err != nil || d.Action != AcceptRejectInvalidState || d.Reason != ReasonWorkerIdentityMismatch {
		t.Fatalf("running other worker accept = (%+v, %v)", d, err)
	}
	// Expired lease -> Unknown(worker_lost), no execution.
	expired, _ := repo.Get(ctx, node2.NodeExecutionID)
	oldLease := time.Now().Add(-time.Minute).UnixMilli()
	if _, err := mustConn(t).ExecContext(ctx,
		`UPDATE crocodile_node_execution SET lease_expire_at = ? WHERE node_execution_id = ?`,
		oldLease, node2.NodeExecutionID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	_ = expired
	unknown, err := repo.AcceptNode(ctx, req2)
	if err != nil || unknown.Action != AcceptUnknown || unknown.Status != NodeUnknown {
		t.Fatalf("expired lease accept = (%+v, %v), want unknown", unknown, err)
	}
	gotUnknown, _ := repo.Get(ctx, node2.NodeExecutionID)
	if gotUnknown.Status != NodeUnknown || gotUnknown.LastError != "worker_lost" {
		t.Fatalf("expired lease node = %+v", gotUnknown)
	}
	// Repeated RPC on Unknown returns unknown, never executes.
	again, err := repo.AcceptNode(ctx, req2)
	if err != nil || again.Action != AcceptUnknown || again.Status != NodeUnknown {
		t.Fatalf("unknown repeat accept = (%+v, %v), want unknown", again, err)
	}

	// Terminal state returns cached result, never executes or overwrites.
	root3, _, node3 := setupBatch4DispatchedNode(t, "req-p4-terminal", 5)
	req3 := batch4AcceptReq(root3, node3, 5, "worker-1", "run-1")
	if d, err := repo.AcceptNode(ctx, req3); err != nil || d.Action != AcceptExecute {
		t.Fatalf("accept for terminal = (%+v, %v)", d, err)
	}
	ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node3.NodeExecutionID,
		RootExecutionID: root3.RootExecutionID,
		WorkerID:        "worker-1",
		WorkerRunID:     "run-1",
		ExecutionToken:  5,
		Status:          NodeSucceeded,
		ResultCode:      0,
		ResultSummary:   "ok",
	})
	if err != nil || !ok {
		t.Fatalf("FinishNode(Succeeded) = (%v, %v)", ok, err)
	}
	cached, err := repo.AcceptNode(ctx, req3)
	if err != nil || cached.Action != AcceptReturnCached || cached.Status != NodeSucceeded {
		t.Fatalf("terminal accept = (%+v, %v), want return_cached/Succeeded", cached, err)
	}
	if cached.Node == nil || cached.Node.ResultCode != 0 || cached.Node.WorkerRunID != "run-1" {
		t.Fatalf("cached node = %+v", cached.Node)
	}

	// Running/Unknown node whose own execution_token differs from the request
	// token must be rejected as stale (never treated as already_running).
	root4, _, node4 := setupBatch4DispatchedNode(t, "req-p4-node-token", 5)
	req4 := batch4AcceptReq(root4, node4, 5, "worker-1", "run-token")
	if d, err := repo.AcceptNode(ctx, req4); err != nil || d.Action != AcceptExecute {
		t.Fatalf("accept for node token check = (%+v, %v)", d, err)
	}
	activateFence(t, root4.ShardID, 6, "owner-a", "inst-a")
	staleRunning, err := repo.AcceptNode(ctx, batch4AcceptReq(root4, node4, 6, "worker-1", "run-token"))
	if err != nil || staleRunning.Action != AcceptRejectStale || staleRunning.Reason != ReasonStaleFencingToken {
		t.Fatalf("running node with mismatched node token = (%+v, %v), want reject_stale", staleRunning, err)
	}
	if _, err := mustConn(t).ExecContext(ctx,
		`UPDATE crocodile_node_execution SET status = ? WHERE node_execution_id = ?`,
		string(NodeUnknown), node4.NodeExecutionID); err != nil {
		t.Fatalf("force unknown node: %v", err)
	}
	staleUnknown, err := repo.AcceptNode(ctx, batch4AcceptReq(root4, node4, 6, "worker-1", "run-token"))
	if err != nil || staleUnknown.Action != AcceptRejectStale || staleUnknown.Reason != ReasonStaleFencingToken {
		t.Fatalf("unknown node with mismatched node token = (%+v, %v), want reject_stale", staleUnknown, err)
	}
	if got, _ := repo.Get(ctx, node4.NodeExecutionID); got.Status != NodeUnknown || got.ExecutionToken != 5 {
		t.Fatalf("node mutated by stale node token reject: %+v", got)
	}
}

func TestBatch4AcceptConcurrentOnlyOneExecutes(t *testing.T) {
	ctx := context.Background()
	root, _, node := setupBatch4DispatchedNode(t, "req-p4-concurrent", 5)
	repo := NewMySQLNodeExecutionRepo()
	req := batch4AcceptReq(root, node, 5, "worker-1", "run-1")

	const workers = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make([]AcceptDecision, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = repo.AcceptNode(ctx, req)
		}(i)
	}
	close(start)
	wg.Wait()

	executes, already := 0, 0
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("concurrent AcceptNode[%d] error = %v", i, errs[i])
		}
		switch results[i].Action {
		case AcceptExecute:
			executes++
		case AcceptAlreadyRunning:
			already++
		default:
			t.Fatalf("concurrent AcceptNode[%d] decision = %+v", i, results[i])
		}
	}
	if executes != 1 || already != workers-1 {
		t.Fatalf("concurrent accept = %d execute / %d already_running, want 1 / %d", executes, already, workers-1)
	}
	got, _ := repo.Get(ctx, node.NodeExecutionID)
	if got.Status != NodeRunning || got.WorkerID != "worker-1" || got.WorkerRunID != "run-1" {
		t.Fatalf("node after concurrent accept = %+v", got)
	}
}

func TestBatch4AcceptRacesP3RedispatchAndRootCancel(t *testing.T) {
	ctx := context.Background()
	setupBatch2DB(t)
	conn := mustConn(t)
	t.Cleanup(func() { _ = conn.Close() })
	setupBatch2Tree(t, conn)
	shard := ShardOfTask("100")
	activateFence(t, shard, 61, "owner-a", "inst-a")
	rootRepo := NewMySQLRootExecutionRepo()
	nodeRepo := NewMySQLNodeExecutionRepo()

	// P3 RedispatchNode vs P4 AcceptNode: both use fence -> Root -> Node.
	for i := 0; i < 8; i++ {
		key := manualRootKey(t, "100", fmt.Sprintf("req-p4-race-redispatch-%d", i))
		root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicyAllow)
		if err != nil || !created {
			t.Fatalf("create root %d = (%+v, %v, %v)", i, root, created, err)
		}
		nodes, err := nodeRepo.ListByRoot(ctx, root.RootExecutionID)
		if err != nil || len(nodes) != 3 {
			t.Fatalf("list nodes %d = %v, %v", i, len(nodes), err)
		}
		node := nodes[0]
		if ok, err := nodeRepo.DispatchNode(ctx, node.NodeExecutionID, 61, "owner-a", "worker-1"); err != nil || !ok {
			t.Fatalf("dispatch root %d = (%v, %v)", i, ok, err)
		}
		req := batch4AcceptReq(root, node, 61, "worker-1", "run-race")
		var wg sync.WaitGroup
		start := make(chan struct{})
		var dec AcceptDecision
		var acceptErr, redispatchErr error
		var redispatched bool
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			dec, acceptErr = nodeRepo.AcceptNode(ctx, req)
		}()
		go func() {
			defer wg.Done()
			<-start
			redispatched, redispatchErr = nodeRepo.RedispatchNode(ctx, node.NodeExecutionID, 61, "worker-2")
		}()
		close(start)
		wg.Wait()
		if acceptErr != nil || dec.Action != AcceptExecute {
			t.Fatalf("race %d accept = (%+v, %v), want execute", i, dec, acceptErr)
		}
		if redispatchErr != nil && !errors.Is(redispatchErr, ErrNodeNotDispatchable) {
			t.Fatalf("race %d redispatch error = %v (deadlock/lock inversion?)", i, redispatchErr)
		}
		if redispatchErr == nil && !redispatched {
			t.Fatalf("race %d redispatch returned (false, nil)", i)
		}
		got, _ := nodeRepo.Get(ctx, node.NodeExecutionID)
		if got.Status != NodeRunning || got.WorkerID != "worker-1" || got.WorkerRunID != "run-race" {
			t.Fatalf("race %d node = %+v", i, got)
		}
	}

	// P3 RequestRootCancel (Root -> Node, no fence) vs P4 Accept (fence -> Root -> Node).
	activateFence(t, shard, 61, "owner-a", "inst-a")
	for i := 0; i < 8; i++ {
		key := manualRootKey(t, "100", fmt.Sprintf("req-p4-race-cancel-%d", i))
		root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicyAllow)
		if err != nil || !created {
			t.Fatalf("create cancel root %d = (%+v, %v, %v)", i, root, created, err)
		}
		nodes, err := nodeRepo.ListByRoot(ctx, root.RootExecutionID)
		if err != nil || len(nodes) != 3 {
			t.Fatalf("list cancel nodes %d = %v, %v", i, len(nodes), err)
		}
		node := nodes[0]
		if ok, err := nodeRepo.DispatchNode(ctx, node.NodeExecutionID, 61, "owner-a", "worker-1"); err != nil || !ok {
			t.Fatalf("dispatch cancel root %d = (%v, %v)", i, ok, err)
		}
		req := batch4AcceptReq(root, node, 61, "worker-1", "run-cancel-race")
		var wg sync.WaitGroup
		start := make(chan struct{})
		var dec AcceptDecision
		var acceptErr, cancelErr error
		var cancelOK bool
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			dec, acceptErr = nodeRepo.AcceptNode(ctx, req)
		}()
		go func() {
			defer wg.Done()
			<-start
			cancelOK, cancelErr = rootRepo.RequestRootCancel(ctx, root.RootExecutionID, "race cancel")
		}()
		close(start)
		wg.Wait()
		if cancelErr != nil || !cancelOK {
			t.Fatalf("race %d root cancel = (%v, %v)", i, cancelOK, cancelErr)
		}
		if acceptErr != nil {
			t.Fatalf("race %d accept error = %v (deadlock/lock inversion?)", i, acceptErr)
		}
		gotRoot, _ := rootRepo.Get(ctx, root.RootExecutionID)
		gotNode, _ := nodeRepo.Get(ctx, node.NodeExecutionID)
		if !gotRoot.CancelRequested {
			t.Fatalf("race %d cancel_requested not persisted", i)
		}
		switch dec.Action {
		case AcceptExecute:
			if gotNode.Status != NodeRunning || gotNode.WorkerID != "worker-1" || !gotNode.CancelRequested {
				t.Fatalf("race %d accept-won inconsistent node = %+v", i, gotNode)
			}
			if gotRoot.Status != RootRunning {
				t.Fatalf("race %d accept-won root = %+v", i, gotRoot)
			}
		case AcceptRejectRootCanceled:
			if gotNode.Status != NodeDispatched || gotNode.WorkerID != "" {
				t.Fatalf("race %d cancel-won inconsistent node = %+v", i, gotNode)
			}
		default:
			t.Fatalf("race %d unexpected accept decision = %+v", i, dec)
		}
	}
}

func TestBatch4AcceptContextCancelLeavesNodeDispatched(t *testing.T) {
	root, _, node := setupBatch4DispatchedNode(t, "req-p4-ctx-cancel", 5)
	repo := NewMySQLNodeExecutionRepo()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	decision, err := repo.AcceptNode(ctx, batch4AcceptReq(root, node, 5, "worker-1", "run-1"))
	if decision.Action != AcceptUnavailable {
		t.Fatalf("canceled ctx AcceptNode() decision = %+v, want unavailable", decision)
	}
	if err == nil {
		t.Fatalf("canceled ctx AcceptNode() error = nil, want non-nil")
	}
	got, _ := repo.Get(context.Background(), node.NodeExecutionID)
	if got.Status != NodeDispatched || got.WorkerID != "" || got.WorkerRunID != "" {
		t.Fatalf("node mutated by canceled-context accept: %+v", got)
	}
}
