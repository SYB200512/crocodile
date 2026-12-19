// Package cluster 封装 etcd 成员发现与分片选主能力。
package cluster

import (
	"context"
	"errors"
)

// ErrLeadershipLost 表示当前实例已不再持有某个分片的领导权。
var ErrLeadershipLost = errors.New("cluster: leadership lost")

// Member 表示一个存活的调度节点实例。
type Member struct {
	NodeID     string `json:"nodeID"`
	InstanceID string `json:"instanceID"`
	Addr       string `json:"addr,omitempty"`
	StartUnix  int64  `json:"startUnix,omitempty"`
}

// MemberSnapshot 表示某个 etcd Revision 下的完整存活实例列表。
type MemberSnapshot struct {
	Members  []Member
	Revision int64
}

// MemberUpdate 表示成员变化通知（始终携带完整成员快照）。
type MemberUpdate struct {
	Snapshot MemberSnapshot
	Reset    bool
}

// Membership 成员发现接口。
// Watch 语义：调用方从 Snapshot 获取 Revision，然后传入 fromRev，内部从 fromRev+1 开始监听；
// 断线/Compaction 时会重新 Snapshot 并以 Reset=true 发出完整成员列表。
type Membership interface {
	Register(ctx context.Context, inst Member) error
	// Unregister 只删除 inst 自己的成员 Key，必须使用独立超时 Context。
	Unregister(ctx context.Context, inst Member) error
	Snapshot(ctx context.Context) (MemberSnapshot, error)
	Watch(ctx context.Context, fromRev int64) (<-chan MemberUpdate, error)
	// SessionDone 在 Session 租约丢失或关闭时关闭。
	SessionDone() <-chan struct{}
}

// ShardElection 单个逻辑分片的选主接口。
type ShardElection interface {
	// Campaign 阻塞直到成为 Leader 返回 nil；ctx 取消或出错返回非 nil。
	// 返回 nil 后不再持续监听领导权，由调用方通过 WatchLeadership 监控。
	Campaign(ctx context.Context, value string) error
	// Resign 主动释放领导权，必须使用独立超时 Context。
	Resign(ctx context.Context) error
	// WatchLeadership 在 Campaign 返回 nil 后调用：
	// 先 Get Leader Key 确认值等于 value，再从 Get.Revision+1 Watch；
	// Key 不存在、值变化、被删除或无法确认时返回 ErrLeadershipLost；ctx 取消返回 ctx.Err()。
	WatchLeadership(ctx context.Context, value string) error
}

// Coordinator 组合成员发现与选主能力的协调器。
type Coordinator interface {
	Membership
	NewElection(shardID int) ShardElection
	Close() error
}

// Config etcd 连接配置。
type Config struct {
	Endpoints   []string
	DialTimeout int64 // 毫秒
	LeaseTTL    int64 // 毫秒
	KeyPrefix   string
}
