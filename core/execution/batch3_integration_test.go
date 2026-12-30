package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
)

func setupBatch3Root(t *testing.T, requestID string) (*sql.Conn, *RootExecution, []NodeExecution) {
	t.Helper()
	setupBatch2DB(t)
	conn := mustConn(t)
	t.Cleanup(func() { _ = conn.Close() })
	setupBatch2Tree(t, conn)
	key := manualRootKey(t, "100", requestID)
	root, created, err := NewRootCreator().CreateRootWithSnapshot(context.Background(), key, PolicySkip)
	if err != nil || !created {
		t.Fatalf("CreateRootWithSnapshot() = (%+v, %v, %v)", root, created, err)
	}
	nodes, err := NewMySQLNodeExecutionRepo().ListByRoot(context.Background(), root.RootExecutionID)
	if err != nil {
		t.Fatalf("ListByRoot() error = %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("len(nodes) = %d, want 3", len(nodes))
	}
	for _, n := range nodes {
		if n.ShardID != root.ShardID {
			t.Fatalf("node shard = %d, want root shard %d", n.ShardID, root.ShardID)
		}
	}
	return conn, root, nodes
}

func activateFence(t *testing.T, shardID int, token uint64, ownerNode, ownerInstance string) {
	t.Helper()
	ok, err := NewMySQLShardFenceRepo().Activate(context.Background(), shardID, token, ownerNode, ownerInstance)
	if err != nil || !ok {
		t.Fatalf("Activate(shard=%d, token=%d) = (%v, %v), want (true, nil)", shardID, token, ok, err)
	}
}

func TestBatch3MasterDispatchFenceAndTokenChecks(t *testing.T) {
	ctx := context.Background()
	conn, root, nodes := setupBatch3Root(t, "req-dispatch-basic")
	shard := ShardOfTask("100")
	if root.ShardID != shard {
		t.Fatalf("root.ShardID = %d, want ShardOfTask(100) = %d", root.ShardID, shard)
	}
	activateFence(t, shard, 5, "owner-a", "inst-a")

	nodeRepo := NewMySQLNodeExecutionRepo()
	node0 := nodes[0]
	node1 := nodes[1]
	node2 := nodes[2]

	// Stale and not-yet-active tokens fail closed before any state change.
	if _, err := nodeRepo.DispatchNode(ctx, node0.NodeExecutionID, 4, "owner-a", "worker-1"); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("dispatch stale token error = %v, want ErrStaleFencingToken", err)
	}
	if _, err := nodeRepo.DispatchNode(ctx, node0.NodeExecutionID, 6, "owner-a", "worker-1"); !errors.Is(err, ErrTokenNotActive) {
		t.Fatalf("dispatch future token error = %v, want ErrTokenNotActive", err)
	}
	got, _ := nodeRepo.Get(ctx, node0.NodeExecutionID)
	if got.Status != NodePending || got.ExecutionToken != 0 || got.DispatchAttempt != 0 {
		t.Fatalf("node mutated after rejected dispatch: %+v", got)
	}

	ok, err := nodeRepo.DispatchNode(ctx, node0.NodeExecutionID, 5, "owner-a", "worker-1")
	if err != nil || !ok {
		t.Fatalf("DispatchNode() = (%v, %v), want (true, nil)", ok, err)
	}
	got, _ = nodeRepo.Get(ctx, node0.NodeExecutionID)
	if got.Status != NodeDispatched || got.ExecutionToken != 5 || got.Owner != "owner-a" ||
		got.DispatchAttempt != 1 || got.DispatchedAt == 0 || got.DispatchUncertain {
		t.Fatalf("dispatched node = %+v", got)
	}
	gotRoot, _ := NewMySQLRootExecutionRepo().Get(ctx, root.RootExecutionID)
	if gotRoot.Status != RootRunning || gotRoot.StartedAt == 0 {
		t.Fatalf("root after dispatch = %+v", gotRoot)
	}
	// Repeated first dispatch on a Dispatched node must be rejected.
	if _, err := nodeRepo.DispatchNode(ctx, node0.NodeExecutionID, 5, "owner-a", "worker-1"); !errors.Is(err, ErrNodeNotDispatchable) {
		t.Fatalf("re-dispatch Pending path error = %v, want ErrNodeNotDispatchable", err)
	}

	// Redispatch upgrades an older Dispatched owner token.
	activateFence(t, shard, 7, "owner-b", "inst-b")
	if _, err := nodeRepo.RedispatchNode(ctx, node0.NodeExecutionID, 5, "worker-1"); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("redispatch stale token error = %v, want ErrStaleFencingToken", err)
	}
	ok, err = nodeRepo.RedispatchNode(ctx, node0.NodeExecutionID, 7, "worker-1")
	if err != nil || !ok {
		t.Fatalf("RedispatchNode() = (%v, %v), want (true, nil)", ok, err)
	}
	got, _ = nodeRepo.Get(ctx, node0.NodeExecutionID)
	if got.Status != NodeDispatched || got.ExecutionToken != 7 || got.DispatchAttempt != 2 {
		t.Fatalf("redispatched node = %+v", got)
	}

	// Node shard mismatch is rejected (whole-tree ownership).
	if _, err := conn.ExecContext(ctx, "UPDATE crocodile_node_execution SET shard_id = ? WHERE node_execution_id = ?",
		(shard+1)%256, node1.NodeExecutionID); err != nil {
		t.Fatalf("corrupt node shard: %v", err)
	}
	otherShard := (shard + 1) % 256
	activateFence(t, otherShard, 8, "owner-b", "inst-b")
	if _, err := nodeRepo.DispatchNode(ctx, node1.NodeExecutionID, 8, "owner-b", "worker-1"); !errors.Is(err, ErrShardOwnershipMismatch) {
		t.Fatalf("node shard mismatch dispatch error = %v, want ErrShardOwnershipMismatch", err)
	}

	// Root shard mismatch against ShardOf(rootTaskID) is rejected.
	if _, err := conn.ExecContext(ctx, "UPDATE crocodile_task_execution SET shard_id = ? WHERE root_execution_id = ?",
		otherShard, root.RootExecutionID); err != nil {
		t.Fatalf("corrupt root shard: %v", err)
	}
	if _, err := nodeRepo.DispatchNode(ctx, node2.NodeExecutionID, 7, "owner-b", "worker-1"); !errors.Is(err, ErrShardOwnershipMismatch) {
		t.Fatalf("root shard mismatch dispatch error = %v, want ErrShardOwnershipMismatch", err)
	}

	// A lower token can never overwrite the activated higher MySQL token.
	if ok, err := NewMySQLShardFenceRepo().Activate(ctx, shard, 3, "owner-old", "inst-old"); err != nil || ok {
		t.Fatalf("stale fence Activate() = (%v, %v), want (false, nil)", ok, err)
	}
	gotFence, err := NewMySQLShardFenceRepo().Get(ctx, shard)
	if err != nil || gotFence.CurrentToken != 7 || gotFence.OwnerNodeID != "owner-b" || gotFence.OwnerInstance != "inst-b" {
		t.Fatalf("fence after stale activation = %+v, %v", gotFence, err)
	}
}

func TestBatch3RootCancelPendingAndDispatchGate(t *testing.T) {
	ctx := context.Background()
	_, root, nodes := setupBatch3Root(t, "req-cancel-pending")
	shard := root.ShardID
	activateFence(t, shard, 5, "owner-a", "inst-a")
	rootRepo := NewMySQLRootExecutionRepo()
	nodeRepo := NewMySQLNodeExecutionRepo()

	ok, err := rootRepo.RequestRootCancel(ctx, root.RootExecutionID, "operator cancel")
	if err != nil || !ok {
		t.Fatalf("RequestRootCancel() = (%v, %v), want (true, nil)", ok, err)
	}
	gotRoot, _ := rootRepo.Get(ctx, root.RootExecutionID)
	if gotRoot.Status != RootCanceled || !gotRoot.CancelRequested || gotRoot.CancelRequestedAt == 0 ||
		gotRoot.CancelReason != "operator cancel" || gotRoot.FinishedAt == 0 {
		t.Fatalf("root after pending cancel = %+v", gotRoot)
	}
	for _, n := range nodes {
		got, _ := nodeRepo.Get(ctx, n.NodeExecutionID)
		if got.Status != NodeCanceled || !got.CancelRequested || got.CancelReason != "operator cancel" || got.FinishedAt == 0 {
			t.Fatalf("node after root cancel = %+v", got)
		}
	}
	// Master must not first-dispatch any node after cancel commit.
	if _, err := nodeRepo.DispatchNode(ctx, nodes[0].NodeExecutionID, 5, "owner-a", "worker-1"); !errors.Is(err, ErrRootCanceled) {
		t.Fatalf("dispatch after cancel error = %v, want ErrRootCanceled", err)
	}
	// Repeating cancellation on an already terminal root is a no-op false.
	ok2, err := rootRepo.RequestRootCancel(ctx, root.RootExecutionID, "again")
	if err != nil || ok2 {
		t.Fatalf("repeated RequestRootCancel() = (%v, %v), want (false, nil)", ok2, err)
	}
}

func TestBatch3RootCancelRunningKeepsExecutionFacts(t *testing.T) {
	ctx := context.Background()
	conn, root, nodes := setupBatch3Root(t, "req-cancel-running")
	shard := root.ShardID
	activateFence(t, shard, 5, "owner-a", "inst-a")
	nodeRepo := NewMySQLNodeExecutionRepo()
	rootRepo := NewMySQLRootExecutionRepo()
	node0, node1, node2 := nodes[0], nodes[1], nodes[2]

	if ok, err := nodeRepo.DispatchNode(ctx, node0.NodeExecutionID, 5, "owner-a", "worker-1"); err != nil || !ok {
		t.Fatalf("DispatchNode() = (%v, %v)", ok, err)
	}
	// Simulate Worker acceptance of node1 before cancellation.
	if _, err := conn.ExecContext(ctx, "UPDATE crocodile_node_execution SET status = ? WHERE node_execution_id = ?",
		string(NodeRunning), node1.NodeExecutionID); err != nil {
		t.Fatalf("mark node1 running: %v", err)
	}
	ok, err := rootRepo.RequestRootCancel(ctx, root.RootExecutionID, "cancel running")
	if err != nil || !ok {
		t.Fatalf("RequestRootCancel() = (%v, %v), want (true, nil)", ok, err)
	}
	gotRoot, _ := rootRepo.Get(ctx, root.RootExecutionID)
	if gotRoot.Status != RootRunning || !gotRoot.CancelRequested || gotRoot.CancelReason != "cancel running" {
		t.Fatalf("running root after cancel = %+v", gotRoot)
	}
	if got, _ := nodeRepo.Get(ctx, node0.NodeExecutionID); got.Status != NodeDispatched || got.ExecutionToken != 5 {
		t.Fatalf("dispatched node overwritten by cancel: %+v", got)
	}
	if got, _ := nodeRepo.Get(ctx, node1.NodeExecutionID); got.Status != NodeRunning {
		t.Fatalf("running node overwritten by cancel: %+v", got)
	}
	// New first dispatch and redispatch are blocked by cancel_requested.
	if _, err := nodeRepo.DispatchNode(ctx, node2.NodeExecutionID, 5, "owner-a", "worker-1"); !errors.Is(err, ErrRootCanceled) {
		t.Fatalf("new dispatch after running cancel error = %v, want ErrRootCanceled", err)
	}
	if _, err := nodeRepo.RedispatchNode(ctx, node0.NodeExecutionID, 5, "worker-1"); !errors.Is(err, ErrRootCanceled) {
		t.Fatalf("redispatch after running cancel error = %v, want ErrRootCanceled", err)
	}
	// Repeated cancel on Running root remains idempotent true.
	if ok, err := rootRepo.RequestRootCancel(ctx, root.RootExecutionID, "cancel running"); err != nil || !ok {
		t.Fatalf("repeated RequestRootCancel() = (%v, %v), want (true, nil)", ok, err)
	}
}

func TestBatch3RootCancelRacesDispatchConsistently(t *testing.T) {
	ctx := context.Background()
	setupBatch2DB(t)
	conn := mustConn(t)
	t.Cleanup(func() { _ = conn.Close() })
	setupBatch2Tree(t, conn)
	rootRepo := NewMySQLRootExecutionRepo()
	nodeRepo := NewMySQLNodeExecutionRepo()
	shard := ShardOfTask("100")
	activateFence(t, shard, 50, "owner-a", "inst-a")

	for i := 0; i < 6; i++ {
		key := manualRootKey(t, "100", fmt.Sprintf("req-cancel-race-%d", i))
		root, created, err := NewRootCreator().CreateRootWithSnapshot(ctx, key, PolicyAllow)
		if err != nil || !created {
			t.Fatalf("create race root %d = (%+v, %v, %v)", i, root, created, err)
		}
		nodes, err := nodeRepo.ListByRoot(ctx, root.RootExecutionID)
		if err != nil || len(nodes) != 3 {
			t.Fatalf("list race nodes %d = %v, %v", i, len(nodes), err)
		}
		node := nodes[0]
		var wg sync.WaitGroup
		start := make(chan struct{})
		var dispatchErr error
		var cancelOK bool
		var cancelErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, dispatchErr = nodeRepo.DispatchNode(ctx, node.NodeExecutionID, 50, "owner-a", "worker-1")
		}()
		go func() {
			defer wg.Done()
			<-start
			cancelOK, cancelErr = rootRepo.RequestRootCancel(ctx, root.RootExecutionID, "race")
		}()
		close(start)
		wg.Wait()
		if cancelErr != nil || !cancelOK {
			t.Fatalf("race %d cancel = (%v, %v), want (true, nil)", i, cancelOK, cancelErr)
		}
		gotRoot, _ := rootRepo.Get(ctx, root.RootExecutionID)
		gotNode, _ := nodeRepo.Get(ctx, node.NodeExecutionID)
		if !gotRoot.CancelRequested {
			t.Fatalf("race %d cancel_requested not persisted: %+v", i, gotRoot)
		}
		if dispatchErr == nil {
			if gotRoot.Status != RootRunning || gotNode.Status != NodeDispatched || gotNode.ExecutionToken != 50 {
				t.Fatalf("race %d dispatch-won inconsistency: root=%+v node=%+v", i, gotRoot, gotNode)
			}
		} else {
			if !errors.Is(dispatchErr, ErrRootCanceled) {
				t.Fatalf("race %d dispatch err = %v, want ErrRootCanceled", i, dispatchErr)
			}
			if gotRoot.Status != RootCanceled || gotNode.Status != NodeCanceled {
				t.Fatalf("race %d cancel-won inconsistency: root=%+v node=%+v", i, gotRoot, gotNode)
			}
		}
	}
}
