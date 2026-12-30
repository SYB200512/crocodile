package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func etcdEndpoints(t *testing.T) []string {
	t.Helper()
	raw := os.Getenv("CROCODILE_TEST_ETCD_ENDPOINTS")
	if raw == "" {
		t.Skip("CROCODILE_TEST_ETCD_ENDPOINTS not set; skip real etcd integration test")
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		t.Skip("CROCODILE_TEST_ETCD_ENDPOINTS empty")
	}
	return out
}

func newTestCoord(t *testing.T, prefix string, ttl time.Duration) *EtcdCoordinator {
	t.Helper()
	c, err := NewEtcdCoordinator(Config{
		Endpoints:   etcdEndpoints(t),
		DialTimeout: int64(5 * time.Second / time.Millisecond),
		LeaseTTL:    int64(ttl / time.Millisecond),
		KeyPrefix:   prefix,
	})
	if err != nil {
		t.Fatalf("NewEtcdCoordinator: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestEtcdRealMembershipWatchAndUnregister(t *testing.T) {
	prefix := fmt.Sprintf("/croc-test-%d", time.Now().UnixNano())
	ctx := context.Background()
	c1 := newTestCoord(t, prefix, 5*time.Second)
	c2 := newTestCoord(t, prefix, 5*time.Second)

	a := Member{NodeID: "n1", InstanceID: "n1-a"}
	b := Member{NodeID: "n1", InstanceID: "n1-b"}
	if err := c1.Register(ctx, a); err != nil {
		t.Fatal(err)
	}
	snap, err := c1.Snapshot(ctx)
	if err != nil || len(snap.Members) != 1 {
		t.Fatalf("snap=%+v err=%v", snap, err)
	}
	// Watch 从 Snapshot.Revision+1 开始，不丢中间注册
	ch, err := c2.Watch(ctx, snap.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if err := c2.Register(ctx, b); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(5 * time.Second)
	got := false
	for !got {
		select {
		case u := <-ch:
			if len(u.Snapshot.Members) == 2 {
				got = true
			}
		case <-deadline:
			t.Fatal("watch did not observe second member")
		}
	}
	// 同 nodeID 注销只删自己的 key
	if err := c1.Unregister(ctx, a); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	snap, _ = c1.Snapshot(ctx)
	if len(snap.Members) != 1 || snap.Members[0].InstanceID != "n1-b" {
		t.Fatalf("unexpected members after unregister: %+v", snap.Members)
	}
}

func TestEtcdRealCampaignResignAndCancel(t *testing.T) {
	prefix := fmt.Sprintf("/croc-test-%d", time.Now().UnixNano())
	ctx := context.Background()
	c1 := newTestCoord(t, prefix, 5*time.Second)
	c2 := newTestCoord(t, prefix, 5*time.Second)

	e1 := c1.NewElection(1)
	e2 := c2.NewElection(1)
	cctx1, cancel1 := context.WithCancel(ctx)
	defer cancel1()
	if err := e1.Campaign(cctx1, "inst-1"); err != nil {
		t.Fatalf("campaign1: %v", err)
	}
	got2 := make(chan error, 1)
	go func() { got2 <- e2.Campaign(ctx, "inst-2") }()
	select {
	case err := <-got2:
		t.Fatalf("second campaign should block, got %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	// Campaign 返回成功后取消其 ctx 不会自动释放 Leadership，必须显式 Resign。
	cancel1()
	select {
	case err := <-got2:
		t.Fatalf("leadership should not be released by ctx cancel, got %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
	err := e1.Resign(rctx)
	rcancel()
	if err != nil {
		t.Fatalf("resign: %v", err)
	}
	select {
	case err := <-got2:
		if err != nil {
			t.Fatalf("second campaign failed after resign: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second campaign did not acquire after resign")
	}

	// 等待中取消后 key 被清理，后续节点可立即成为 leader
	e3 := c1.NewElection(2)
	if err := e3.Campaign(ctx, "inst-1"); err != nil {
		t.Fatal(err)
	}
	e4 := c2.NewElection(2)
	waitCtx, waitCancel := context.WithCancel(ctx)
	waitDone := make(chan error, 1)
	go func() { waitDone <- e4.Campaign(waitCtx, "inst-2") }()
	time.Sleep(200 * time.Millisecond)
	waitCancel()
	select {
	case err := <-waitDone:
		if err == nil {
			t.Fatal("canceled waiting campaign should return error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("canceled campaign did not return")
	}
	e5 := c2.NewElection(2)
	wctx, wcancel := context.WithTimeout(ctx, time.Second)
	if err := e5.Campaign(wctx, "inst-3"); err == nil {
		t.Fatal("third campaign should still wait behind existing leader")
	}
	wcancel()
	rctx2, rcancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	_ = e3.Resign(rctx2)
	rcancel2()
	wctx2, wcancel2 := context.WithTimeout(ctx, 3*time.Second)
	if err := e5.Campaign(wctx2, "inst-3"); err != nil {
		t.Fatalf("campaign after resign failed: %v", err)
	}
	wcancel2()
}

func TestEtcdRealFenceTokenMonotonicTxn(t *testing.T) {
	prefix := fmt.Sprintf("/croc-test-%d", time.Now().UnixNano())
	ctx := context.Background()
	c1 := newTestCoord(t, prefix, 5*time.Second)
	c2 := newTestCoord(t, prefix, 5*time.Second)

	e1 := c1.NewElection(1)
	if err := e1.Campaign(ctx, "inst-1"); err != nil {
		t.Fatalf("campaign1: %v", err)
	}
	if err := e1.ConfirmLeadership(ctx, "inst-1"); err != nil {
		t.Fatalf("ConfirmLeadership() = %v", err)
	}
	t1, err := e1.AllocateFenceToken(ctx)
	if err != nil || t1 != 1 {
		t.Fatalf("first AllocateFenceToken() = (%d, %v), want (1, nil)", t1, err)
	}
	t2, err := e1.AllocateFenceToken(ctx)
	if err != nil || t2 != 2 {
		t.Fatalf("second AllocateFenceToken() = (%d, %v), want (2, nil)", t2, err)
	}

	// 并发分配：Txn 保证不会产生重复 Token，冲突方 fail-closed。
	const workers = 8
	results := make(chan uint64, workers)
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			tok, err := e1.AllocateFenceToken(ctx)
			if err != nil {
				errs <- err
				return
			}
			results <- tok
		}()
	}
	seen := map[uint64]bool{t1: true, t2: true}
	success := 0
	for i := 0; i < workers; i++ {
		select {
		case tok := <-results:
			if seen[tok] {
				t.Fatalf("duplicate fence token %d allocated", tok)
			}
			seen[tok] = true
			success++
		case err := <-errs:
			if !errors.Is(err, ErrFenceTokenTxnConflict) {
				t.Fatalf("concurrent AllocateFenceToken() unconsidered error = %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent fence allocation timed out")
		}
	}
	if success == 0 {
		t.Fatal("no concurrent fence allocation succeeded")
	}

	// 新实例接管后分配更高 Token；旧 Leader 不能再分配或通过确认。
	e2 := c2.NewElection(1)
	got2 := make(chan error, 1)
	go func() { got2 <- e2.Campaign(ctx, "inst-2") }()
	rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
	if err := e1.Resign(rctx); err != nil {
		rcancel()
		t.Fatalf("resign: %v", err)
	}
	rcancel()
	select {
	case err := <-got2:
		if err != nil {
			t.Fatalf("campaign2: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second campaign did not acquire after resign")
	}
	if err := e1.ConfirmLeadership(ctx, "inst-1"); err == nil {
		t.Fatal("old leader ConfirmLeadership() = nil, want ErrLeadershipLost")
	}
	if _, err := e1.AllocateFenceToken(ctx); err == nil {
		t.Fatal("old leader AllocateFenceToken() = nil, want failure")
	}
	t3, err := e2.AllocateFenceToken(ctx)
	if err != nil || t3 <= t2 {
		t.Fatalf("new leader AllocateFenceToken() = (%d, %v), want > %d", t3, err, t2)
	}

	// 数据损坏与溢出必须 fail-closed。
	corruptPrefix := fmt.Sprintf("%s-corrupt-%d", prefix, time.Now().UnixNano())
	cc := newTestCoord(t, corruptPrefix, 5*time.Second)
	ce := cc.NewElection(7)
	if err := ce.Campaign(ctx, "inst-c"); err != nil {
		t.Fatal(err)
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: etcdEndpoints(t), DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Put(ctx, ce.(*etcdElection).fenceKey(), "not-a-number"); err != nil {
		t.Fatal(err)
	}
	if _, err := ce.AllocateFenceToken(ctx); !errors.Is(err, ErrFenceTokenCorrupt) {
		t.Fatalf("corrupt fence token error = %v, want ErrFenceTokenCorrupt", err)
	}
	if _, err := client.Put(ctx, ce.(*etcdElection).fenceKey(), "18446744073709551615"); err != nil {
		t.Fatal(err)
	}
	if _, err := ce.AllocateFenceToken(ctx); !errors.Is(err, ErrFenceTokenOverflow) {
		t.Fatalf("overflow fence token error = %v, want ErrFenceTokenOverflow", err)
	}
}

func TestEtcdRealWatchLeadership(t *testing.T) {
	prefix := fmt.Sprintf("/croc-test-%d", time.Now().UnixNano())
	ctx := context.Background()
	c1 := newTestCoord(t, prefix, 5*time.Second)
	client, err := clientv3.New(clientv3.Config{Endpoints: etcdEndpoints(t), DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	e := c1.NewElection(9)
	if err := e.Campaign(ctx, "inst-1"); err != nil {
		t.Fatal(err)
	}
	watchDone := make(chan error, 1)
	go func() { watchDone <- e.WatchLeadership(ctx, "inst-1") }()
	time.Sleep(200 * time.Millisecond)
	// 通过撤销 Session 租约使 Leader Key 删除
	rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
	_, err = client.Revoke(rctx, c1.LeaseID())
	rcancel()
	if err != nil {
		t.Fatalf("revoke: %v", err)
	}
	select {
	case err := <-watchDone:
		if err != ErrLeadershipLost {
			t.Fatalf("want ErrLeadershipLost, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WatchLeadership did not notice revoked leader key")
	}

	// 竞态场景：Campaign 成功后 Key 已被删除，再调用 WatchLeadership 应直接失败（Get 不存在）。
	c2 := newTestCoord(t, prefix, 5*time.Second)
	e2 := c2.NewElection(10)
	if err := e2.Campaign(ctx, "inst-2"); err != nil {
		t.Fatal(err)
	}
	rctx2, rcancel2 := context.WithTimeout(ctx, 3*time.Second)
	if _, err := client.Revoke(rctx2, c2.LeaseID()); err != nil {
		rcancel2()
		t.Fatalf("revoke: %v", err)
	}
	rcancel2()
	// WaitLeadership should attempt Get first and fail immediately with ErrLeadershipLost
	wctx, wcancel := context.WithTimeout(ctx, 2*time.Second)
	if err := e2.WatchLeadership(wctx, "inst-2"); err != ErrLeadershipLost {
		wcancel()
		t.Fatalf("want ErrLeadershipLost for missing leader key, got %v", err)
	}
	wcancel()
}

func TestEtcdRealCompactionReset(t *testing.T) {
	prefix := fmt.Sprintf("/croc-test-%d", time.Now().UnixNano())
	ctx := context.Background()
	c := newTestCoord(t, prefix, 5*time.Second)
	_ = c.Register(ctx, Member{NodeID: "n1", InstanceID: "a"})
	snap, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// 取得一个较旧 revision
	oldRev := snap.Revision
	client, err := clientv3.New(clientv3.Config{Endpoints: etcdEndpoints(t), DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for i := 0; i < 5; i++ {
		if _, err := client.Put(ctx, fmt.Sprintf("%s/dummy-%d", prefix, i), "x"); err != nil {
			t.Fatal(err)
		}
	}
	resp, _ := client.Get(ctx, prefix+"/dummy-4")
	if _, err := client.Compact(ctx, resp.Header.Revision); err != nil {
		t.Fatalf("compact: %v", err)
	}
	ch, err := c.Watch(ctx, oldRev)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case u := <-ch:
		if !u.Reset {
			t.Fatalf("expected Reset update after compaction, got %+v", u)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("watch did not emit Reset after compaction")
	}
}

// tcpCutProxy 用于在真实 etcd 集成测试中模拟连接断开：关闭全部转发连接后恢复监听。
type tcpCutProxy struct {
	target string
	addr   string
	mu     sync.Mutex
	ln     net.Listener
	conns  map[net.Conn]struct{}
	closed bool
}

func newTCPCutProxy(t *testing.T, target string) *tcpCutProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &tcpCutProxy{target: target, addr: ln.Addr().String(), conns: make(map[net.Conn]struct{})}
	p.serve(ln)
	return p
}

func (p *tcpCutProxy) serve(ln net.Listener) {
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.forward(c)
		}
	}()
}

func (p *tcpCutProxy) forward(c net.Conn) {
	up, err := net.DialTimeout("tcp", p.target, 3*time.Second)
	if err != nil {
		_ = c.Close()
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = c.Close()
		_ = up.Close()
		return
	}
	p.conns[c] = struct{}{}
	p.conns[up] = struct{}{}
	p.mu.Unlock()
	go func() {
		_, _ = io.Copy(up, c)
		_ = up.Close()
	}()
	_, _ = io.Copy(c, up)
	_ = c.Close()
	p.mu.Lock()
	delete(p.conns, c)
	delete(p.conns, up)
	p.mu.Unlock()
}

func (p *tcpCutProxy) cutAndRestart(t *testing.T) {
	t.Helper()
	p.mu.Lock()
	ln := p.ln
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	time.Sleep(100 * time.Millisecond)
	newLn, err := net.Listen("tcp", p.addr)
	if err != nil {
		t.Fatalf("restart proxy listen: %v", err)
	}
	p.serve(newLn)
}

func (p *tcpCutProxy) Close() {
	p.mu.Lock()
	p.closed = true
	for c := range p.conns {
		_ = c.Close()
	}
	ln := p.ln
	p.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
}

// TestEtcdRealWatchReconnectAfterDisconnect 模拟连接断开，验证 Watch 在上层
// 连接中断后重新 Snapshot（Get）并恢复成员变更通知，不丢最终成员状态。
func TestEtcdRealWatchReconnectAfterDisconnect(t *testing.T) {
	ep := etcdEndpoints(t)[0]
	proxy := newTCPCutProxy(t, ep)
	defer proxy.Close()
	prefix := fmt.Sprintf("/croc-test-%d", time.Now().UnixNano())
	ctx := context.Background()
	c, err := NewEtcdCoordinator(Config{
		Endpoints:   []string{proxy.addr},
		DialTimeout: int64(5 * time.Second / time.Millisecond),
		LeaseTTL:    int64(5 * time.Second / time.Millisecond),
		KeyPrefix:   prefix,
	})
	if err != nil {
		t.Fatalf("NewEtcdCoordinator: %v", err)
	}
	defer c.Close()
	if err := c.Register(ctx, Member{NodeID: "n1", InstanceID: "a"}); err != nil {
		t.Fatal(err)
	}
	snap, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := c.Watch(ctx, snap.Revision)
	if err != nil {
		t.Fatal(err)
	}
	proxy.cutAndRestart(t)
	// 等待连接恢复后注册新成员，Watch 必须最终通知到包含两个成员的快照。
	regErr := make(chan error, 1)
	go func() {
		deadline := time.Now().Add(15 * time.Second)
		for {
			if err := c.Register(ctx, Member{NodeID: "n2", InstanceID: "b"}); err == nil {
				regErr <- nil
				return
			}
			if time.Now().After(deadline) {
				regErr <- fmt.Errorf("register after reconnect timeout")
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
	}()
	select {
	case err := <-regErr:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("register after disconnect timeout")
	}
	deadline := time.After(20 * time.Second)
	for {
		select {
		case u, ok := <-ch:
			if !ok {
				// Watch 循环断线后退避重建；继续等待新通道结果不可取，直接重新 Watch。
				ch, err = c.Watch(ctx, snap.Revision)
				if err != nil {
					t.Fatal(err)
				}
				continue
			}
			if len(u.Snapshot.Members) == 2 {
				return
			}
		case <-deadline:
			t.Fatal("watch did not recover after disconnect")
		}
	}
}
