package cluster

import (
	"context"
	"testing"
	"time"
)

func TestMemoryMembershipWatchRevision(t *testing.T) {
	c := NewMemoryCoordinator()
	defer c.Close()
	ctx := context.Background()
	a := Member{NodeID: "n1", InstanceID: "n1-a"}
	b := Member{NodeID: "n1", InstanceID: "n1-b"}
	if err := c.Register(ctx, a); err != nil {
		t.Fatal(err)
	}
	snap, err := c.Snapshot(ctx)
	if err != nil || len(snap.Members) != 1 {
		t.Fatalf("snapshot=%+v err=%v", snap, err)
	}
	ch, err := c.Watch(ctx, snap.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Register(ctx, b); err != nil {
		t.Fatal(err)
	}
	select {
	case u := <-ch:
		if len(u.Snapshot.Members) != 2 {
			t.Fatalf("want 2 members, got %d", len(u.Snapshot.Members))
		}
	case <-time.After(time.Second):
		t.Fatal("watch did not receive member update")
	}
	// 同 nodeID 注销只删自己的 key
	if err := c.Unregister(ctx, a); err != nil {
		t.Fatal(err)
	}
	snap, _ = c.Snapshot(ctx)
	if len(snap.Members) != 1 || snap.Members[0].InstanceID != "n1-b" {
		t.Fatalf("unexpected members after unregister: %+v", snap.Members)
	}
}

func TestMemoryWatchCompactionReset(t *testing.T) {
	c := NewMemoryCoordinator()
	defer c.Close()
	ctx := context.Background()
	_ = c.Register(ctx, Member{NodeID: "n1", InstanceID: "a"})
	snap, _ := c.Snapshot(ctx)
	ch, _ := c.Watch(ctx, snap.Revision)
	_ = c.Register(ctx, Member{NodeID: "n2", InstanceID: "b"})
	<-ch // consume normal update
	c.AdvanceRevision()
	c.AdvanceRevision()
	c.Compact()
	select {
	case u := <-ch:
		if !u.Reset {
			t.Fatalf("expected Reset update after compaction, got %+v", u)
		}
	case <-time.After(time.Second):
		t.Fatal("no reset update after compaction")
	}
}

func TestMemoryElectionResignAndCancel(t *testing.T) {
	c := NewMemoryCoordinator()
	defer c.Close()
	ctx := context.Background()
	ea := c.NewElection(7)
	eb := c.NewElection(7)
	if err := ea.Campaign(ctx, "inst-a"); err != nil {
		t.Fatal(err)
	}
	gotB := make(chan error, 1)
	go func() { gotB <- eb.Campaign(ctx, "inst-b") }()
	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-gotB:
		t.Fatalf("b should wait, got %v", err)
	default:
	}
	if c.Leadership(7) != "inst-a" {
		t.Fatalf("leader=%q", c.Leadership(7))
	}
	if err := ea.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-gotB:
		if err != nil {
			t.Fatalf("b campaign failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("b did not take over after resign")
	}
	if c.Leadership(7) != "inst-b" {
		t.Fatalf("leader=%q", c.Leadership(7))
	}
	// 等待中取消不会成为 leader
	ec := c.NewElection(8)
	ed := c.NewElection(8)
	_ = ec.Campaign(ctx, "inst-a")
	cctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- ed.Campaign(cctx, "inst-b") }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-done; err == nil {
		t.Fatal("canceled campaign should not succeed")
	}
	if c.Leadership(8) != "inst-a" {
		t.Fatalf("leader=%q", c.Leadership(8))
	}
}

func TestMemoryWatchLeadershipLost(t *testing.T) {
	c := NewMemoryCoordinator()
	defer c.Close()
	ctx := context.Background()
	e := c.NewElection(3)
	if err := e.Campaign(ctx, "inst-a"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.WatchLeadership(ctx, "inst-a") }()
	time.Sleep(20 * time.Millisecond)
	_ = e.Resign(ctx)
	select {
	case err := <-done:
		if err != ErrLeadershipLost {
			t.Fatalf("want ErrLeadershipLost, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("watch leadership did not report lost")
	}
	// session 失效
	e2 := c.NewElection(4)
	_ = e2.Campaign(ctx, "inst-a")
	go func() { done <- e2.WatchLeadership(ctx, "inst-a") }()
	time.Sleep(20 * time.Millisecond)
	c.ExpireSession()
	select {
	case err := <-done:
		if err != ErrLeadershipLost {
			t.Fatalf("want ErrLeadershipLost after session expire, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("watch leadership did not report lost after session expire")
	}
}
