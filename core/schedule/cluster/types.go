// Package cluster 封装 etcd 成员发现与分片选主能力。
package cluster

import (
	"context"
	"errors"
)

// ErrLeadershipLost 表示当前实例已不再持有某个分片的领导权。
var ErrLeadershipLost = errors.New("cluster: leadership lost")

// Fencing Token 分配失败时的 fail-closed 哨兵错误。
var (
	// ErrFenceTokenTxnConflict 表示 etcd Txn 的比较条件不满足（Leader Key
	// CreateRevision 或 Fence Key ModRevision 已变化），不得使用旧 Token。
	ErrFenceTokenTxnConflict = errors.New("cluster: fence token txn conflict")
	// ErrFenceTokenCorrupt 表示 Fence Key 既存值不是规范十进制 uint64。
	ErrFenceTokenCorrupt = errors.New("cluster: fence token value corrupt")
	// ErrFenceTokenOverflow 表示 Fence Token 已达 uint64 上限，禁止回绕。
	ErrFenceTokenOverflow = errors.New("cluster: fence token overflow")
)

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
	// AllocateFenceToken 必须在 Campaign 成功后调用。etcd 实现使用单个 Txn，
	// 同时比较 Leader Key 的 CreateRevision 等于本次获胜 Revision 与 Fence Key
	// 的 ModRevision 等于读取时版本，只有全部满足才原子递增并返回新 Token。
	// 任何比较失败、数据损坏、溢出或 etcd 不可用均返回错误（fail-closed），
	// 调用方不得进入 Owned。
	AllocateFenceToken(ctx context.Context) (uint64, error)
	// ConfirmLeadership 再次读取 Leader Key，确认当前 Value 与本次实例一致且
	// CreateRevision 仍等于获胜 Revision；失败返回 ErrLeadershipLost。
	ConfirmLeadership(ctx context.Context, value string) error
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
