package schedule

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// TestOwnershipFenceActivationSuccess verifies the strict order:
// Campaign success -> etcd Txn token -> MySQL Activate -> ConfirmLeadership ->
// Loading/Owned, with the activated token matching the allocated token.
func TestOwnershipFenceActivationSuccess(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	var repo *fakeFenceRepo
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, func(cfg *ownConfig) {
		repo = cfg.fenceRepo.(*fakeFenceRepo)
	})
	waitFor(t, 5*time.Second, "owned after fence activation", func() bool {
		if !m.isOwnedShard("task-1") {
			return false
		}
		_, ok := s.GetTask("task-1")
		return ok
	})
	sid := shardIDOf("node-1", []string{"node-1"}, "task-1")
	ins := m.inspect(sid)
	if ins.state != shardOwned || !ins.owned || ins.fenceToken == 0 {
		t.Fatalf("unexpected owned state after activation: %+v", ins)
	}
	if got := repo.currentToken(sid); got != ins.fenceToken {
		t.Fatalf("MySQL activated token = %d, want %d", got, ins.fenceToken)
	}
	found := false
	for _, act := range repo.snapshotActivations() {
		if act.ShardID == sid {
			found = true
			if act.Token != ins.fenceToken || act.OwnerNode != "node-1" || act.OwnerInstance != "inst-1" {
				t.Fatalf("unexpected activation for shard %d: %+v", sid, act)
			}
		}
	}
	if !found {
		t.Fatalf("no fence activation recorded for shard %d", sid)
	}
}

// TestOwnershipFenceMySQLActivationFailureNeverOwned verifies that a MySQL
// activation failure abandons leadership and never transitions to Owned/Loading.
func TestOwnershipFenceMySQLActivationFailureNeverOwned(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	var attempts int32
	var repo *fakeFenceRepo
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, func(cfg *ownConfig) {
		repo = cfg.fenceRepo.(*fakeFenceRepo)
		repo.activateHook = func(ctx context.Context, shardID int, token uint64, ownerNode, ownerInstance string) (bool, error) {
			atomic.AddInt32(&attempts, 1)
			return false, errors.New("mysql primary unavailable")
		}
	})
	sid := shardIDOf("node-1", []string{"node-1"}, "task-1")
	waitFor(t, 5*time.Second, "activation attempted and leadership abandoned", func() bool {
		return atomic.LoadInt32(&attempts) > 0 && len(cl.resignSnapshot()) > 0
	})
	waitFor(t, 2*time.Second, "shard released after activation failure", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardUnowned && !cur.owned && !cur.leadership && cur.fenceToken == 0
	})
	if m.isOwnedShard("task-1") {
		t.Fatal("shard became owned despite fence activation failure")
	}
	if _, ok := s.GetTask("task-1"); ok {
		t.Fatal("tasks loaded despite fence activation failure")
	}
	if len(repo.snapshotActivations()) != 0 {
		t.Fatalf("rejected activation recorded as active: %+v", repo.snapshotActivations())
	}
}

// TestOwnershipFenceEtcdTxnFailureSkipsMySQL verifies that an etcd Txn conflict
// prevents MySQL activation entirely and never enters Owned.
func TestOwnershipFenceEtcdTxnFailureSkipsMySQL(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	cl.allocateFenceHook = func(e *fakeElection, ctx context.Context) (uint64, error) {
		return 0, errFenceTxnConflictForTest
	}
	var repo *fakeFenceRepo
	_, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, func(cfg *ownConfig) {
		repo = cfg.fenceRepo.(*fakeFenceRepo)
	})
	sid := shardIDOf("node-1", []string{"node-1"}, "task-1")
	waitFor(t, 5*time.Second, "resigned after txn conflict", func() bool {
		return len(cl.resignSnapshot()) > 0
	})
	waitFor(t, 2*time.Second, "shard unowned after txn conflict", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardUnowned && !cur.owned && cur.fenceToken == 0
	})
	if len(repo.snapshotActivations()) != 0 {
		t.Fatalf("MySQL activation called despite etcd txn failure: %+v", repo.snapshotActivations())
	}
	if m.isOwnedShard("task-1") {
		t.Fatal("shard became owned despite etcd txn failure")
	}
}

var errFenceTxnConflictForTest = errors.New("injected fence txn conflict")

// TestOwnershipFenceConfirmLeadershipFailureNeverOwned verifies that MySQL
// activation success alone does not grant execution right when leadership
// confirmation fails.
func TestOwnershipFenceConfirmLeadershipFailureNeverOwned(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	var campaigns int32
	cl.campaignHook = func(e *fakeElection, ctx context.Context, value string) error {
		if atomic.AddInt32(&campaigns, 1) > 1 {
			return errors.New("stop retry")
		}
		return e.defaultCampaign(ctx, value)
	}
	cl.confirmHook = func(e *fakeElection, ctx context.Context, value string) error {
		return errFenceConfirmForTest
	}
	var repo *fakeFenceRepo
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, func(cfg *ownConfig) {
		repo = cfg.fenceRepo.(*fakeFenceRepo)
	})
	sid := shardIDOf("node-1", []string{"node-1"}, "task-1")
	waitFor(t, 5*time.Second, "activation happened then leadership abandoned", func() bool {
		return len(repo.snapshotActivations()) > 0 && len(cl.resignSnapshot()) > 0
	})
	waitFor(t, 2*time.Second, "shard unowned after confirm failure", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardUnowned && !cur.owned && !cur.leadership
	})
	if _, ok := s.GetTask("task-1"); ok {
		t.Fatal("tasks loaded despite ConfirmLeadership failure")
	}
}

var errFenceConfirmForTest = errors.New("injected leadership confirmation failure")

// TestOwnershipFenceLostDuringActivation verifies that WatchLeadership losing
// leadership during activation cancels the activation context so MySQL is
// never activated and the shard cannot become Owned.
func TestOwnershipFenceLostDuringActivation(t *testing.T) {
	cl := newFakeCluster()
	src := newFakeSource("task-1")
	var allocateCalls int32
	cl.allocateFenceHook = func(e *fakeElection, ctx context.Context) (uint64, error) {
		atomic.AddInt32(&allocateCalls, 1)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	cl.watchHook = func(e *fakeElection, ctx context.Context, value string) error {
		return errFenceLeadershipLostForTest
	}
	var repo *fakeFenceRepo
	s, m, _ := newOwnNode(t, cl, "node-1", "inst-1", src, func(cfg *ownConfig) {
		repo = cfg.fenceRepo.(*fakeFenceRepo)
	})
	sid := shardIDOf("node-1", []string{"node-1"}, "task-1")
	waitFor(t, 5*time.Second, "leadership lost during activation", func() bool {
		return atomic.LoadInt32(&allocateCalls) > 0 && len(cl.resignSnapshot()) > 0
	})
	waitFor(t, 2*time.Second, "shard released after leadership loss", func() bool {
		cur := m.inspect(sid)
		return cur.state == shardUnowned && !cur.owned && cur.fenceToken == 0
	})
	if len(repo.snapshotActivations()) != 0 || m.isOwnedShard("task-1") {
		t.Fatalf("shard activated/owned after leadership loss: acts=%+v", repo.snapshotActivations())
	}
	if _, ok := s.GetTask("task-1"); ok {
		t.Fatal("tasks loaded despite leadership loss during activation")
	}
}

var errFenceLeadershipLostForTest = errors.New("injected leadership lost")
