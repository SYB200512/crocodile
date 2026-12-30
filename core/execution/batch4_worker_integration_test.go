package execution

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
)

func setupBatch4WorkerBase(t *testing.T) (*sql.Conn, int) {
	t.Helper()
	setupBatch2DB(t)
	conn := mustConn(t)
	t.Cleanup(func() { _ = conn.Close() })
	setupBatch2Tree(t, conn)
	shard := ShardOfTask("100")
	activateFence(t, shard, 7, "owner-a", "inst-a")
	return conn, shard
}

func createBatch4DispatchedNode(t *testing.T, requestID string, token uint64) (*RootExecution, NodeExecution) {
	t.Helper()
	ctx := context.Background()
	key := manualRootKey(t, "100", requestID)
	root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicyAllow)
	if err != nil || !created {
		t.Fatalf("CreateRootWithSnapshot(%s) = (%+v, %v, %v)", requestID, root, created, err)
	}
	nodes, err := NewMySQLNodeExecutionRepo().ListByRoot(ctx, root.RootExecutionID)
	if err != nil || len(nodes) != 3 {
		t.Fatalf("ListByRoot(%s) = (%d, %v)", requestID, len(nodes), err)
	}
	ok, err := NewMySQLNodeExecutionRepo().DispatchNode(ctx, nodes[0].NodeExecutionID, token, "owner-a", "worker-1")
	if err != nil || !ok {
		t.Fatalf("DispatchNode(%s) = (%v, %v)", requestID, ok, err)
	}
	got, err := NewMySQLNodeExecutionRepo().Get(ctx, nodes[0].NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(dispatched %s) error = %v", requestID, err)
	}
	return root, *got
}

func acceptBatch4Node(t *testing.T, root *RootExecution, node NodeExecution, token uint64, workerID, runID string) NodeExecution {
	t.Helper()
	decision, err := NewMySQLNodeExecutionRepo().AcceptNode(context.Background(),
		batch4AcceptReq(root, node, token, workerID, runID))
	if err != nil || decision.Action != AcceptExecute {
		t.Fatalf("AcceptNode(%s, %s) = (%+v, %v), want execute", node.NodeExecutionID, workerID, decision, err)
	}
	got, err := NewMySQLNodeExecutionRepo().Get(context.Background(), node.NodeExecutionID)
	if err != nil {
		t.Fatalf("Get(accepted node) error = %v", err)
	}
	return *got
}

func TestBatch4FinishNodeRules(t *testing.T) {
	ctx := context.Background()
	_, _ = setupBatch4WorkerBase(t)
	root, node := createBatch4DispatchedNode(t, "req-p4-finish", 7)
	accepted := acceptBatch4Node(t, root, node, 7, "worker-1", "run-finish")
	if accepted.Status != NodeRunning {
		t.Fatalf("accepted status = %s, want Running", accepted.Status)
	}
	repo := NewMySQLNodeExecutionRepo()

	// Identity binding must match before any terminal write is accepted.
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-other", WorkerRunID: "run-finish", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "wrong worker",
	}); err != nil || ok {
		t.Fatalf("FinishNode(wrong worker) = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-finish", ExecutionToken: 8,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "wrong token",
	}); err != nil || ok {
		t.Fatalf("FinishNode(wrong token) = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: "root-other",
		WorkerID: "worker-1", WorkerRunID: "run-finish", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0,
	}); !errors.Is(err, ErrShardOwnershipMismatch) || ok {
		t.Fatalf("FinishNode(wrong root) = (%v, %v), want ErrShardOwnershipMismatch", ok, err)
	}
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-other", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0,
	}); err != nil || ok {
		t.Fatalf("FinishNode(stale worker_run_id) = (%v, %v), want (false, nil)", ok, err)
	}
	got, _ := repo.Get(ctx, node.NodeExecutionID)
	if got.Status != NodeRunning {
		t.Fatalf("node mutated by rejected finish: %+v", got)
	}

	ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-finish", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "ok", LastError: "",
	})
	if err != nil || !ok {
		t.Fatalf("FinishNode(Succeeded) = (%v, %v), want (true, nil)", ok, err)
	}
	finished, _ := repo.Get(ctx, node.NodeExecutionID)
	if finished.Status != NodeSucceeded || finished.ResultCode != 0 || finished.ResultSummary != "ok" ||
		finished.FinishedAt == 0 || finished.WorkerRunID != "run-finish" {
		t.Fatalf("finished node = %+v", finished)
	}

	// Same terminal status is idempotently absorbed without rewriting the result.
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-finish", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 99, ResultSummary: "rewritten",
	}); err != nil || !ok {
		t.Fatalf("idempotent FinishNode() = (%v, %v), want (true, nil)", ok, err)
	}
	afterIdem, _ := repo.Get(ctx, node.NodeExecutionID)
	if afterIdem.ResultSummary != "ok" || afterIdem.ResultCode != 0 {
		t.Fatalf("idempotent finish overwrote terminal result: %+v", afterIdem)
	}
	// Conflicting terminal status is rejected, never overwrites Succeeded.
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-finish", ExecutionToken: 7,
		Status: NodeFailed, ResultCode: 1, ResultSummary: "conflict",
	}); err != nil || ok {
		t.Fatalf("conflicting FinishNode() = (%v, %v), want (false, nil)", ok, err)
	}
	afterConflict, _ := repo.Get(ctx, node.NodeExecutionID)
	if afterConflict.Status != NodeSucceeded || afterConflict.ResultSummary != "ok" {
		t.Fatalf("conflicting finish overwrote terminal: %+v", afterConflict)
	}

	// A Dispatched node that was canceled before accept is terminal and cannot
	// be rewritten into another terminal state.
	root2, node2 := createBatch4DispatchedNode(t, "req-p4-finish-canceled", 7)
	cancelRes, err := repo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: node2.NodeExecutionID,
		RootExecutionID: root2.RootExecutionID,
		FencingToken:    7,
		Reason:          "cancel before accept",
	})
	if err != nil || cancelRes.Outcome != NodeCancelOutcomeDispatchedCanceled {
		t.Fatalf("CancelNodeExecution(Dispatched) = (%+v, %v)", cancelRes, err)
	}
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: node2.NodeExecutionID, RootExecutionID: root2.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-x", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "overwrite",
	}); err != nil || ok {
		t.Fatalf("FinishNode(Canceled->Succeeded) = (%v, %v), want (false, nil)", ok, err)
	}
	stillCanceled, _ := repo.Get(ctx, node2.NodeExecutionID)
	if stillCanceled.Status != NodeCanceled || !stillCanceled.CancelRequested {
		t.Fatalf("canceled node overwritten: %+v", stillCanceled)
	}
}

func TestBatch4CancelNodeExecutionOutcomes(t *testing.T) {
	ctx := context.Background()
	_, _ = setupBatch4WorkerBase(t)
	repo := NewMySQLNodeExecutionRepo()
	nodeRepo := repo

	// 1) Token/identity validation on a Dispatched node.
	root, node := createBatch4DispatchedNode(t, "req-p4-cancel-tokens", 7)
	if res, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID, FencingToken: 6,
	}); err != nil || res.Outcome != NodeCancelOutcomeStaleToken || res.Reason != ReasonStaleFencingToken {
		t.Fatalf("cancel stale token = (%+v, %v)", res, err)
	}
	if res, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID, FencingToken: 8,
	}); err != nil || res.Outcome != NodeCancelOutcomeTokenNotActive {
		t.Fatalf("cancel future token = (%+v, %v)", res, err)
	}
	if res, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: "root-other", FencingToken: 7,
	}); err != nil || res.Outcome != NodeCancelOutcomeIdentityMismatch {
		t.Fatalf("cancel identity mismatch = (%+v, %v)", res, err)
	}
	if res, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: "node-not-exist", RootExecutionID: root.RootExecutionID, FencingToken: 7,
	}); err != nil || res.Outcome != NodeCancelOutcomeNotFound {
		t.Fatalf("cancel not found = (%+v, %v)", res, err)
	}
	stillDispatched, _ := repo.Get(ctx, node.NodeExecutionID)
	if stillDispatched.Status != NodeDispatched || stillDispatched.CancelRequested {
		t.Fatalf("rejected cancel mutated node: %+v", stillDispatched)
	}

	// 2) Dispatched CAS -> Canceled; Worker acceptance later sees terminal cache.
	res, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		FencingToken: 7, Reason: "cancel dispatched",
	})
	if err != nil || res.Outcome != NodeCancelOutcomeDispatchedCanceled || res.Node == nil ||
		res.Node.Status != NodeCanceled || !res.Node.CancelRequested ||
		res.Node.CancelRequestedAt == 0 || res.Node.CancelReason != "cancel dispatched" ||
		res.Node.FinishedAt == 0 || res.Node.LastError != "canceled_before_accept" {
		t.Fatalf("cancel Dispatched = (%+v, %v)", res, err)
	}
	if d, err := repo.AcceptNode(ctx, batch4AcceptReq(root, node, 7, "worker-1", "run-1")); err != nil ||
		d.Action != AcceptReturnCached || d.Status != NodeCanceled {
		t.Fatalf("AcceptNode after dispatch-cancel = (%+v, %v), want cached Canceled", d, err)
	}

	// 3) Running cancel request persists intent and keeps Running; repeat keeps timestamp.
	rootRun, nodeRun := createBatch4DispatchedNode(t, "req-p4-cancel-running", 7)
	_ = acceptBatch4Node(t, rootRun, nodeRun, 7, "worker-1", "run-running")
	first, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: nodeRun.NodeExecutionID, RootExecutionID: rootRun.RootExecutionID,
		FencingToken: 7, Reason: "cancel running",
	})
	if err != nil || first.Outcome != NodeCancelOutcomeRunningRequested || first.Node == nil ||
		first.Node.Status != NodeRunning || !first.Node.CancelRequested ||
		first.Node.CancelRequestedAt == 0 || first.Node.CancelReason != "cancel running" {
		t.Fatalf("cancel Running = (%+v, %v)", first, err)
	}
	firstAt := first.Node.CancelRequestedAt
	second, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: nodeRun.NodeExecutionID, RootExecutionID: rootRun.RootExecutionID,
		FencingToken: 7, Reason: "cancel again",
	})
	if err != nil || second.Outcome != NodeCancelOutcomeRunningRequested || second.Node == nil ||
		second.Node.Status != NodeRunning || second.Node.CancelRequestedAt != firstAt {
		t.Fatalf("repeat cancel Running = (%+v, %v)", second, err)
	}
	// Worker confirms actual termination with FinishNode(Canceled).
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: nodeRun.NodeExecutionID, RootExecutionID: rootRun.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-running", ExecutionToken: 7,
		Status: NodeCanceled, ResultCode: -1, LastError: "canceled",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(Canceled) = (%v, %v)", ok, err)
	}
	term, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: nodeRun.NodeExecutionID, RootExecutionID: rootRun.RootExecutionID,
		FencingToken: 7, Reason: "after terminal",
	})
	if err != nil || term.Outcome != NodeCancelOutcomeAlreadyTerminal || term.Node == nil ||
		term.Node.Status != NodeCanceled || term.Reason != "terminal_not_overwritten" {
		t.Fatalf("cancel after Canceled = (%+v, %v)", term, err)
	}

	// 4) Succeeded terminal is never overwritten by cancel.
	rootOK, nodeOK := createBatch4DispatchedNode(t, "req-p4-cancel-succeeded", 7)
	_ = acceptBatch4Node(t, rootOK, nodeOK, 7, "worker-1", "run-ok")
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: nodeOK.NodeExecutionID, RootExecutionID: rootOK.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-ok", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "done",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(Succeeded) = (%v, %v)", ok, err)
	}
	termOK, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: nodeOK.NodeExecutionID, RootExecutionID: rootOK.RootExecutionID,
		FencingToken: 7, Reason: "cancel finished",
	})
	if err != nil || termOK.Outcome != NodeCancelOutcomeAlreadyTerminal || termOK.Node == nil ||
		termOK.Node.Status != NodeSucceeded || termOK.Node.ResultSummary != "done" ||
		resultCodeOf(t, repo, nodeOK.NodeExecutionID) != 0 {
		t.Fatalf("cancel after Succeeded = (%+v, %v)", termOK, err)
	}

	// 5) Unknown cancel only persists cancel_requested=1 and returns Unknown.
	rootUnk, nodeUnk := createBatch4DispatchedNode(t, "req-p4-cancel-unknown", 7)
	_ = acceptBatch4Node(t, rootUnk, nodeUnk, 7, "worker-1", "run-unk")
	if _, err := mustConn(t).ExecContext(ctx,
		`UPDATE crocodile_node_execution SET status = ?, last_error = ? WHERE node_execution_id = ?`,
		string(NodeUnknown), "worker_lost", nodeUnk.NodeExecutionID); err != nil {
		t.Fatalf("mark unknown: %v", err)
	}
	unkRes, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: nodeUnk.NodeExecutionID, RootExecutionID: rootUnk.RootExecutionID,
		FencingToken: 7, Reason: "cancel unknown",
	})
	if err != nil || unkRes.Outcome != NodeCancelOutcomeUnknown || unkRes.Node == nil ||
		unkRes.Node.Status != NodeUnknown || !unkRes.Node.CancelRequested {
		t.Fatalf("cancel Unknown = (%+v, %v)", unkRes, err)
	}

	// 6) Pending node is not dispatchable (not canceled).
	key := manualRootKey(t, "100", "req-p4-cancel-pending")
	pendingRoot, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicyAllow)
	if err != nil || !created {
		t.Fatalf("create pending root = (%+v, %v, %v)", pendingRoot, created, err)
	}
	pendingNodes, err := repo.ListByRoot(ctx, pendingRoot.RootExecutionID)
	if err != nil || len(pendingNodes) != 3 {
		t.Fatalf("pending nodes = (%d, %v)", len(pendingNodes), err)
	}
	notDispatched, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: pendingNodes[1].NodeExecutionID,
		RootExecutionID: pendingRoot.RootExecutionID,
		FencingToken:    7, Reason: "cancel pending",
	})
	if err != nil || notDispatched.Outcome != NodeCancelOutcomeNotDispatched ||
		notDispatched.Node == nil || notDispatched.Node.Status != NodePending {
		t.Fatalf("cancel Pending = (%+v, %v)", notDispatched, err)
	}
	stillPending, _ := repo.Get(ctx, pendingNodes[1].NodeExecutionID)
	if stillPending.Status != NodePending || stillPending.CancelRequested {
		t.Fatalf("pending node mutated by cancel: %+v", stillPending)
	}

	// 7) Missing fence row fails closed for cancel.
	if _, err := mustConn(t).ExecContext(ctx, `DELETE FROM crocodile_shard_fence WHERE shard_id = ?`, root.ShardID); err != nil {
		t.Fatalf("delete fence: %v", err)
	}
	noFence, err := nodeRepo.CancelNodeExecution(ctx, NodeCancelRequest{
		NodeExecutionID: node.NodeExecutionID, RootExecutionID: root.RootExecutionID,
		FencingToken: 7, Reason: "no fence",
	})
	if err != nil || noFence.Outcome != NodeCancelOutcomeTokenNotActive ||
		noFence.Reason != ReasonShardFenceNotInitialized {
		t.Fatalf("cancel without fence = (%+v, %v)", noFence, err)
	}
}

func resultCodeOf(t *testing.T, repo *MySQLNodeExecutionRepo, nodeExecutionID string) int {
	t.Helper()
	n, err := repo.Get(context.Background(), nodeExecutionID)
	if err != nil {
		t.Fatalf("Get(%s) error = %v", nodeExecutionID, err)
	}
	return n.ResultCode
}

func TestBatch4WorkerRestartAndLeaseRecovery(t *testing.T) {
	ctx := context.Background()
	conn, _ := setupBatch4WorkerBase(t)
	repo := NewMySQLNodeExecutionRepo()

	// Node A: accepted by worker-1/run-old and Running.
	rootA, nodeA := createBatch4DispatchedNode(t, "req-p4-restart-a", 7)
	_ = acceptBatch4Node(t, rootA, nodeA, 7, "worker-1", "run-old")

	// Node B: accepted and completed Succeeded by worker-1/run-old.
	rootB, nodeB := createBatch4DispatchedNode(t, "req-p4-restart-b", 7)
	_ = acceptBatch4Node(t, rootB, nodeB, 7, "worker-1", "run-old")
	if ok, err := repo.FinishNode(ctx, NodeFinishRequest{
		NodeExecutionID: nodeB.NodeExecutionID, RootExecutionID: rootB.RootExecutionID,
		WorkerID: "worker-1", WorkerRunID: "run-old", ExecutionToken: 7,
		Status: NodeSucceeded, ResultCode: 0, ResultSummary: "cached",
	}); err != nil || !ok {
		t.Fatalf("FinishNode(Succeeded) = (%v, %v)", ok, err)
	}

	// Node C: Dispatched but never accepted.
	_, nodeC := createBatch4DispatchedNode(t, "req-p4-restart-c", 7)

	// Node D: accepted by another worker instance and Running.
	rootD, nodeD := createBatch4DispatchedNode(t, "req-p4-restart-d", 7)
	_ = acceptBatch4Node(t, rootD, nodeD, 7, "worker-2", "run-other")

	// Worker restart baseline: new run instance marks only older runs of this
	// worker Running as Unknown(worker_restarted_or_lost).
	affected, err := repo.MarkWorkerInterrupted(ctx, "worker-1", "run-new")
	if err != nil || affected != 1 {
		t.Fatalf("MarkWorkerInterrupted() = (%d, %v), want (1, nil)", affected, err)
	}
	gotA, _ := repo.Get(ctx, nodeA.NodeExecutionID)
	if gotA.Status != NodeUnknown || gotA.LastError != "worker_restarted_or_lost" || gotA.WorkerRunID != "run-old" {
		t.Fatalf("node A after restart scan = %+v", gotA)
	}
	gotB, _ := repo.Get(ctx, nodeB.NodeExecutionID)
	if gotB.Status != NodeSucceeded || gotB.ResultSummary != "cached" {
		t.Fatalf("terminal node B overwritten by restart scan: %+v", gotB)
	}
	gotC, _ := repo.Get(ctx, nodeC.NodeExecutionID)
	if gotC.Status != NodeDispatched || gotC.WorkerID != "" {
		t.Fatalf("dispatched node C mutated by restart scan: %+v", gotC)
	}
	gotD, _ := repo.Get(ctx, nodeD.NodeExecutionID)
	if gotD.Status != NodeRunning || gotD.WorkerRunID != "run-other" {
		t.Fatalf("other worker node D mutated by restart scan: %+v", gotD)
	}
	// Repeated RPC for the interrupted node returns Unknown and never executes.
	again, err := repo.AcceptNode(ctx, batch4AcceptReq(rootA, nodeA, 7, "worker-1", "run-new"))
	if err != nil || again.Action != AcceptUnknown || again.Status != NodeUnknown {
		t.Fatalf("AcceptNode(restart unknown) = (%+v, %v), want unknown", again, err)
	}
	// Terminal node repeats return cached result.
	cached, err := repo.AcceptNode(ctx, batch4AcceptReq(rootB, nodeB, 7, "worker-1", "run-new"))
	if err != nil || cached.Action != AcceptReturnCached || cached.Status != NodeSucceeded ||
		cached.Node == nil || cached.Node.ResultSummary != "cached" {
		t.Fatalf("AcceptNode(restart terminal) = (%+v, %v), want cached Succeeded", cached, err)
	}

	// Lease expiration sweep.
	expiredLease := time.Now().Add(-time.Minute).UnixMilli()
	if _, err := conn.ExecContext(ctx,
		`UPDATE crocodile_node_execution SET lease_expire_at = ? WHERE node_execution_id = ?`,
		expiredLease, nodeD.NodeExecutionID); err != nil {
		t.Fatalf("expire node D lease: %v", err)
	}
	// Node E has a valid Running lease and must not be swept.
	rootE, nodeE := createBatch4DispatchedNode(t, "req-p4-restart-e", 7)
	_ = acceptBatch4Node(t, rootE, nodeE, 7, "worker-2", "run-keep")
	swept, err := repo.MarkExpiredLeases(ctx, time.Now().UnixMilli())
	if err != nil || swept != 1 {
		t.Fatalf("MarkExpiredLeases() = (%d, %v), want (1, nil)", swept, err)
	}
	gotD, _ = repo.Get(ctx, nodeD.NodeExecutionID)
	if gotD.Status != NodeUnknown || gotD.LastError != "lease_expired" {
		t.Fatalf("expired node D = %+v", gotD)
	}
	gotE, _ := repo.Get(ctx, nodeE.NodeExecutionID)
	if gotE.Status != NodeRunning || gotE.LastError != "" {
		t.Fatalf("valid lease node E swept: %+v", gotE)
	}

	// Lease renewal only for current Running owner/run/token.
	newLease := time.Now().Add(2 * time.Minute).UnixMilli()
	if ok, err := repo.RenewNodeLease(ctx, nodeE.NodeExecutionID, "worker-2", "run-keep", 7, newLease); err != nil || !ok {
		t.Fatalf("RenewNodeLease(valid) = (%v, %v)", ok, err)
	}
	gotE, _ = repo.Get(ctx, nodeE.NodeExecutionID)
	if gotE.LeaseExpireAt != newLease {
		t.Fatalf("lease_expire_at = %d, want %d", gotE.LeaseExpireAt, newLease)
	}
	for _, tc := range []struct {
		name    string
		worker  string
		runID   string
		token   uint64
		nodeID  string
		wantErr bool
	}{
		{"wrong worker", "worker-x", "run-keep", 7, nodeE.NodeExecutionID, false},
		{"wrong run", "worker-2", "run-x", 7, nodeE.NodeExecutionID, false},
		{"wrong token", "worker-2", "run-keep", 8, nodeE.NodeExecutionID, false},
		{"terminal", "worker-1", "run-old", 7, nodeB.NodeExecutionID, false},
		{"invalid param", "worker-2", "run-keep", 0, nodeE.NodeExecutionID, true},
	} {
		ok, err := repo.RenewNodeLease(ctx, tc.nodeID, tc.worker, tc.runID, tc.token, newLease)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("RenewNodeLease(%s) error = nil, want invalid param", tc.name)
			}
			continue
		}
		if err != nil || ok {
			t.Fatalf("RenewNodeLease(%s) = (%v, %v), want (false, nil)", tc.name, ok, err)
		}
	}
}

func TestBatch4RequestNodeCancelAndTerminalProtection(t *testing.T) {
	ctx := context.Background()
	_, _ = setupBatch4WorkerBase(t)
	repo := NewMySQLNodeExecutionRepo()

	// Dispatched node -> Canceled.
	_, nodeDispatched := createBatch4DispatchedNode(t, "req-p4-reqcancel-d", 7)
	ok, err := repo.RequestNodeCancel(ctx, nodeDispatched.NodeExecutionID, "cancel dispatched")
	if err != nil || !ok {
		t.Fatalf("RequestNodeCancel(Dispatched) = (%v, %v), want (true, nil)", ok, err)
	}
	got, _ := repo.Get(ctx, nodeDispatched.NodeExecutionID)
	if got.Status != NodeCanceled || !got.CancelRequested || got.CancelReason != "cancel dispatched" || got.FinishedAt == 0 {
		t.Fatalf("dispatched after RequestNodeCancel = %+v", got)
	}
	// Repeating on a terminal node returns false and never overwrites.
	if ok, err := repo.RequestNodeCancel(ctx, nodeDispatched.NodeExecutionID, "again"); err != nil || ok {
		t.Fatalf("RequestNodeCancel(terminal) = (%v, %v), want (false, nil)", ok, err)
	}

	// Running node -> only cancel_requested persisted, status preserved.
	rootRun, nodeRun := createBatch4DispatchedNode(t, "req-p4-reqcancel-r", 7)
	_ = acceptBatch4Node(t, rootRun, nodeRun, 7, "worker-1", "run-reqcancel")
	ok, err = repo.RequestNodeCancel(ctx, nodeRun.NodeExecutionID, "cancel running")
	if err != nil || !ok {
		t.Fatalf("RequestNodeCancel(Running) = (%v, %v), want (true, nil)", ok, err)
	}
	gotRun, _ := repo.Get(ctx, nodeRun.NodeExecutionID)
	if gotRun.Status != NodeRunning || !gotRun.CancelRequested || gotRun.CancelReason != "cancel running" {
		t.Fatalf("running after RequestNodeCancel = %+v", gotRun)
	}

	// Pending node is not changed.
	key := manualRootKey(t, "100", "req-p4-reqcancel-p")
	pendingRoot, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicyAllow)
	if err != nil || !created {
		t.Fatalf("create pending root = (%+v, %v, %v)", pendingRoot, created, err)
	}
	pendingNodes, _ := repo.ListByRoot(ctx, pendingRoot.RootExecutionID)
	if ok, err := repo.RequestNodeCancel(ctx, pendingNodes[2].NodeExecutionID, "cancel pending"); err != nil || ok {
		t.Fatalf("RequestNodeCancel(Pending) = (%v, %v), want (false, nil)", ok, err)
	}
}

func TestBatch4AcceptDbUnavailableFailClosed(t *testing.T) {
	ctx := context.Background()
	conn, _ := setupBatch4WorkerBase(t)
	root, node := createBatch4DispatchedNode(t, "req-p4-db-down", 7)

	// Hold a direct connection so we can still inspect the row after breaking
	// the global execution pool.
	if _, err := conn.ExecContext(ctx, "SELECT 1"); err != nil {
		t.Fatalf("direct conn unhealthy: %v", err)
	}
	baseDSN := os.Getenv("CROCODILE_TEST_MYSQL_DSN")
	baseCfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("mysql.ParseDSN() error = %v", err)
	}
	badCfg := *baseCfg
	badCfg.Addr = "127.0.0.1:1"
	badCfg.Timeout = 200 * time.Millisecond
	badCfg.ReadTimeout = 200 * time.Millisecond
	badCfg.WriteTimeout = 200 * time.Millisecond
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(badCfg.FormatDSN()),
		db.MaxIdleConnection(1),
		db.MaxOpenConnection(2),
	); err == nil {
		t.Log("db.NewDb(bad) Ping unexpectedly succeeded; connection errors still fail closed on AcceptNode")
	}
	t.Cleanup(func() {
		_ = db.NewDb(
			db.Drivename("mysql"),
			db.Dsn(baseDSN),
			db.MaxIdleConnection(4),
			db.MaxOpenConnection(10),
		)
	})

	decision, acceptErr := NewMySQLNodeExecutionRepo().AcceptNode(ctx,
		batch4AcceptReq(root, node, 7, "worker-1", "run-down"))
	if decision.Action != AcceptUnavailable || decision.Reason != ReasonExecutionStoreUnavailable {
		t.Fatalf("AcceptNode(db down) decision = %+v, want unavailable/execution_ledger_unavailable", decision)
	}
	if acceptErr == nil {
		t.Fatal("AcceptNode(db down) error = nil, want non-nil")
	}
	var status string
	var workerID sql.NullString
	if err := conn.QueryRowContext(ctx,
		`SELECT status, worker_id FROM crocodile_node_execution WHERE node_execution_id = ?`,
		node.NodeExecutionID).Scan(&status, &workerID); err != nil {
		t.Fatalf("verify node row error = %v", err)
	}
	if status != string(NodeDispatched) || workerID.Valid && workerID.String != "" {
		t.Fatalf("node mutated during DB outage: status=%s worker_id=%v", status, workerID)
	}

	// Read-only primary check must also fail closed rather than reading a replica.
	if err := CheckWritablePrimary(ctx); err == nil {
		t.Fatal("CheckWritablePrimary(db down) error = nil, want non-nil")
	}
}
