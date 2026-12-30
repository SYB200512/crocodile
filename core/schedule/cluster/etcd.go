package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

const (
	defaultDialTimeout = 5 * time.Second
	defaultLeaseTTL    = 10 * time.Second
	minLeaseTTL        = 3 * time.Second
	defaultKeyPrefix   = "/crocodile"
)

// EtcdCoordinator 基于 etcd 的 Coordinator 实现。
type EtcdCoordinator struct {
	client   *clientv3.Client     // etcd 客户端
	session  *concurrency.Session //session即带租约的会话
	prefix   string               //所有key的根前缀
	leaseTTL time.Duration        //记录配置传入的租约TTL
}

// NewEtcdCoordinator 创建连接并建立 Session，连接失败立即返回 error。
func NewEtcdCoordinator(cfg Config) (*EtcdCoordinator, error) {
	//检查配置Endpoints(即etcd集群地址列表)是否为空
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("cluster: endpoints must not be empty")
	}
	//检查配置DialTimeout(即etcd连接超时时间)是否为空
	dialTimeout := time.Duration(cfg.DialTimeout) * time.Millisecond
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	//检查配置LeaseTTL(即租约TTL)是否为空
	leaseTTL := time.Duration(cfg.LeaseTTL) * time.Millisecond
	if leaseTTL <= 0 {
		leaseTTL = defaultLeaseTTL
	}
	//检查配置KeyPrefix(即所有key的根前缀)是否为空
	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = defaultKeyPrefix
	}
	prefix = strings.TrimSuffix(prefix, "/")

	//创建etcd客户端，连接etcd集群
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.Endpoints, //etcd集群地址列表
		DialTimeout: dialTimeout,   //etcd连接超时时间
	})
	if err != nil {
		return nil, fmt.Errorf("cluster: create etcd client failed: %w", err)
	}
	//设置超时时间，检查etcd集群是否健康
	checkCtx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	//向etcd集群发送健康检查请求
	_, err = client.Get(checkCtx, prefix+"/_health")
	cancel()
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("cluster: connect etcd failed: %w", err)
	}
	//先新建ttlSec，将leaseTTL转换为秒级(ttlSec代表租约的过期时间，单位为秒)
	ttlSec := int(leaseTTL / time.Second)
	if ttlSec < 1 {
		ttlSec = int(minLeaseTTL / time.Second)
	}
	//创建etcd会话，设置租约过期时间为ttlSec秒
	session, err := concurrency.NewSession(client, concurrency.WithTTL(ttlSec))
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("cluster: create etcd session failed: %w", err)
	}
	return &EtcdCoordinator{
		client:   client,
		session:  session,
		prefix:   prefix,
		leaseTTL: leaseTTL,
	}, nil
}

// 绑定在EtcdCoordinator实例上的方法，用于生成成员key的前缀
func (c *EtcdCoordinator) memberPrefix() string {
	return c.prefix + "/members/"
}

// 绑定在EtcdCoordinator实例上的方法，用于生成成员key的完整路径
func (c *EtcdCoordinator) memberKey(inst Member) string {
	return c.memberPrefix() + inst.NodeID + "/" + inst.InstanceID
}

// 绑定在EtcdCoordinator实例上的方法，用于注册当前实例成员到etcd集群
// Register 使用 Session 租约写入当前实例成员 Key。
func (c *EtcdCoordinator) Register(ctx context.Context, inst Member) error {
	if inst.NodeID == "" || inst.InstanceID == "" {
		return errors.New("cluster: nodeID and instanceID must not be empty")
	}
	data, err := json.Marshal(inst)
	if err != nil {
		return fmt.Errorf("cluster: marshal member failed: %w", err)
	}
	_, err = c.client.Put(ctx, c.memberKey(inst), string(data), clientv3.WithLease(c.session.Lease()))
	if err != nil {
		return fmt.Errorf("cluster: register member failed: %w", err)
	}
	return nil
}

// Unregister 仅删除自己的成员 Key，不影响同 nodeID 的其他实例。参数inst
func (c *EtcdCoordinator) Unregister(ctx context.Context, inst Member) error {
	if inst.NodeID == "" || inst.InstanceID == "" {
		return errors.New("cluster: nodeID and instanceID must not be empty")
	}
	_, err := c.client.Delete(ctx, c.memberKey(inst))
	if err != nil {
		return fmt.Errorf("cluster: unregister member failed: %w", err)
	}
	return nil
}

// Snapshot 获取当前存活成员完整快照及 etcd Revision。
func (c *EtcdCoordinator) Snapshot(ctx context.Context) (MemberSnapshot, error) {
	//向etcd集群发送获取成员前缀的所有key请求，resp表示响应结果
	resp, err := c.client.Get(ctx, c.memberPrefix(), clientv3.WithPrefix())
	if err != nil {
		return MemberSnapshot{}, fmt.Errorf("cluster: snapshot members failed: %w", err)
	}
	//遍历响应结果，将每个key的value反序列化为Member结构体
	members := make([]Member, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var m Member
		if err := json.Unmarshal(kv.Value, &m); err != nil {
			// 兼容历史/异常数据：至少从 key 路径还原身份。
			parts := strings.Split(strings.TrimPrefix(string(kv.Key), c.memberPrefix()), "/")
			if len(parts) == 2 {
				m = Member{NodeID: parts[0], InstanceID: parts[1]}
			} else {
				continue
			}
		}
		members = append(members, m)
	}
	return MemberSnapshot{Members: members, Revision: resp.Header.Revision}, nil
}

// SessionDone 返回 Session 租约失效信号。
func (c *EtcdCoordinator) SessionDone() <-chan struct{} {
	return c.session.Done()
}

// LeaseID 返回当前 Session 的 lease ID（测试与诊断使用）。
func (c *EtcdCoordinator) LeaseID() clientv3.LeaseID {
	return c.session.Lease()
}

// Close 关闭 Session 与 etcd Client。
func (c *EtcdCoordinator) Close() error {
	if c.session != nil {
		_ = c.session.Close()
	}
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}

// Watch 从 fromRev+1 开始监听成员前缀；断线/Compaction 时重新 Snapshot 并 Reset 通知。
func (c *EtcdCoordinator) Watch(ctx context.Context, fromRev int64) (<-chan MemberUpdate, error) {
	out := make(chan MemberUpdate, 16)
	go c.watchLoop(ctx, fromRev+1, out)
	return out, nil
}

// 绑定在EtcdCoordinator实例上的方法，用于监听成员前缀的更新
func (c *EtcdCoordinator) watchLoop(ctx context.Context, watchRev int64, out chan<- MemberUpdate) {
	defer close(out)
	prefix := c.memberPrefix()
	if watchRev <= 0 {
		watchRev = 1
	}
	for {
		if ctx.Err() != nil || c.sessionExpired() {
			return
		}
		wctx, cancel := context.WithCancel(ctx)
		stopSession := make(chan struct{})
		go func() {
			select {
			case <-c.SessionDone():
				cancel()
			case <-stopSession:
			}
		}()
		wch := c.client.Watch(wctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(watchRev))
		needResync := false
		restart := false
		for !restart && !needResync {
			select {
			case <-ctx.Done():
				cancel()
				close(stopSession)
				return
			case <-c.SessionDone():
				cancel()
				close(stopSession)
				return
			case resp, ok := <-wch:
				if !ok {
					needResync = true
					break
				}
				if resp.Canceled {
					// 包含 ErrCompacted 等情况：重新 Snapshot
					needResync = true
					break
				}
				if len(resp.Events) == 0 {
					continue
				}
				snap, err := c.Snapshot(ctx)
				if err != nil {
					needResync = true
					break
				}
				if !sendUpdate(ctx, c.SessionDone(), out, MemberUpdate{Snapshot: snap}) {
					cancel()
					close(stopSession)
					return
				}
				watchRev = snap.Revision + 1
				restart = true
			}
		}
		cancel()
		close(stopSession)
		if ctx.Err() != nil || c.sessionExpired() {
			return
		}
		if needResync {
			snap, err := c.Snapshot(ctx)
			if err != nil {
				if !sleepDone(ctx, c.SessionDone(), 200*time.Millisecond) {
					return
				}
				continue
			}
			if !sendUpdate(ctx, c.SessionDone(), out, MemberUpdate{Snapshot: snap, Reset: true}) {
				return
			}
			watchRev = snap.Revision + 1
			if !sleepDone(ctx, c.SessionDone(), 100*time.Millisecond) {
				return
			}
		}
	}
}

func (c *EtcdCoordinator) sessionExpired() bool {
	select {
	case <-c.session.Done():
		return true
	default:
		return false
	}
}

func sendUpdate(ctx context.Context, done <-chan struct{}, out chan<- MemberUpdate, u MemberUpdate) bool {
	select {
	case out <- u:
		return true
	case <-ctx.Done():
		return false
	case <-done:
		return false
	}
}

func sleepDone(ctx context.Context, done <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-done:
		return false
	case <-t.C:
		return true
	}
}

// NewElection 为指定 shard 创建 Election 对象。
func (c *EtcdCoordinator) NewElection(shardID int) ShardElection {
	prefix := fmt.Sprintf("%s/shards/%d/election", c.prefix, shardID)
	return &etcdElection{
		c:       c,
		shardID: shardID,
		e:       concurrency.NewElection(c.session, prefix),
	}
}

type etcdElection struct {
	c       *EtcdCoordinator
	shardID int
	e       *concurrency.Election
}

func (e *etcdElection) Campaign(ctx context.Context, value string) error {
	return e.e.Campaign(ctx, value)
}

func (e *etcdElection) Resign(ctx context.Context) error {
	return e.e.Resign(ctx)
}

// WatchLeadership 采用 Get 确认 + 从 Get.Revision+1 Watch 的方式避免漏掉已发生的删除事件。
func (e *etcdElection) WatchLeadership(ctx context.Context, value string) error {
	key := e.e.Key()
	if key == "" {
		return ErrLeadershipLost
	}
	rev, err := e.verify(ctx, key, value)
	if err != nil {
		return err
	}
	watchRev := rev + 1
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		wctx, cancel := context.WithCancel(ctx)
		stopSession := make(chan struct{})
		go func() {
			select {
			case <-e.c.SessionDone():
				cancel()
			case <-stopSession:
			}
		}()
		wch := e.c.client.Watch(wctx, key, clientv3.WithRev(watchRev))
		needRecheck := false
		lost := false
		for !needRecheck && !lost {
			select {
			case <-ctx.Done():
				cancel()
				close(stopSession)
				return ctx.Err()
			case <-e.c.SessionDone():
				cancel()
				close(stopSession)
				return ErrLeadershipLost
			case resp, ok := <-wch:
				if !ok {
					needRecheck = true
					break
				}
				if resp.Canceled {
					needRecheck = true
					break
				}
				for _, ev := range resp.Events {
					if ev.Type == mvccpb.DELETE {
						lost = true
						break
					}
					if string(ev.Kv.Value) != value {
						lost = true
						break
					}
				}
				if resp.Header.Revision+1 > watchRev {
					watchRev = resp.Header.Revision + 1
				}
			}
		}
		cancel()
		close(stopSession)
		if lost {
			return ErrLeadershipLost
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if e.c.sessionExpired() {
			return ErrLeadershipLost
		}
		// Watch 断开后不能认为仍然有效：重新 Get 确认 Leader Key。
		rctx, rcancel := context.WithTimeout(ctx, 2*time.Second)
		rev, err = e.verify(rctx, key, value)
		rcancel()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrLeadershipLost
		}
		watchRev = rev + 1
		if !sleepDone(ctx, e.c.SessionDone(), 50*time.Millisecond) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrLeadershipLost
		}
	}
}

// verify Get Leader Key 并确认 Value 等于 value，返回 Get 的 Header.Revision。
func (e *etcdElection) verify(ctx context.Context, key, value string) (int64, error) {
	resp, err := e.c.client.Get(ctx, key)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, ErrLeadershipLost
	}
	if len(resp.Kvs) == 0 || string(resp.Kvs[0].Value) != value {
		return 0, ErrLeadershipLost
	}
	return resp.Header.Revision, nil
}

func (e *etcdElection) leaderKeyAndWonRevision() (string, int64, error) {
	key := e.e.Key()
	rev := e.e.Rev()
	if key == "" || rev <= 0 {
		return "", 0, ErrLeadershipLost
	}
	return key, rev, nil
}

func (e *etcdElection) fenceKey() string {
	return fmt.Sprintf("%s/shards/%d/fence", e.c.prefix, e.shardID)
}

// AllocateFenceToken atomically increments the etcd Fence Key if and only if
// the Leader Key is still the exact key created by this election win and the
// Fence Key has not changed since it was read.
func (e *etcdElection) AllocateFenceToken(ctx context.Context) (uint64, error) {
	leaderKey, wonRev, err := e.leaderKeyAndWonRevision()
	if err != nil {
		return 0, err
	}
	fenceKey := e.fenceKey()
	resp, err := e.c.client.Get(ctx, fenceKey)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("cluster: read fence token failed: %w", err)
	}
	var old uint64
	var modRev int64
	switch len(resp.Kvs) {
	case 0:
		modRev = 0
	case 1:
		raw := string(resp.Kvs[0].Value)
		parsed, parseErr := strconv.ParseUint(raw, 10, 64)
		if parseErr != nil || strconv.FormatUint(parsed, 10) != raw {
			return 0, fmt.Errorf("%w: %q", ErrFenceTokenCorrupt, raw)
		}
		old = parsed
		modRev = resp.Kvs[0].ModRevision
	default:
		return 0, ErrFenceTokenCorrupt
	}
	if old == math.MaxUint64 {
		return 0, ErrFenceTokenOverflow
	}
	next := old + 1
	txnResp, err := e.c.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.CreateRevision(leaderKey), "=", wonRev),
			clientv3.Compare(clientv3.ModRevision(fenceKey), "=", modRev),
		).
		Then(clientv3.OpPut(fenceKey, strconv.FormatUint(next, 10))).
		Commit()
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, fmt.Errorf("cluster: fence token txn failed: %w", err)
	}
	if !txnResp.Succeeded {
		return 0, ErrFenceTokenTxnConflict
	}
	return next, nil
}

// ConfirmLeadership verifies the Leader Key still carries value and its
// CreateRevision is still the revision won by this election.
func (e *etcdElection) ConfirmLeadership(ctx context.Context, value string) error {
	leaderKey, wonRev, err := e.leaderKeyAndWonRevision()
	if err != nil {
		return err
	}
	resp, err := e.c.client.Get(ctx, leaderKey)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrLeadershipLost
	}
	if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != value || resp.Kvs[0].CreateRevision != wonRev {
		return ErrLeadershipLost
	}
	return nil
}
