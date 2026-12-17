package shard

import (
	"fmt"
	"hash/crc32"
	"strconv"
)

const (
	// defaultShardCount 默认逻辑分片数量。
	defaultShardCount = 256
	// defaultNodeVirtuals 默认每节点虚拟节点数量。
	// 说明：1000 仅为依据均衡性测试选取的经验默认值，并非任何场景下的绝对最优值。
	defaultNodeVirtuals = 1000
)

// Config 分片配置。
type Config struct {
	NodeID       string   // 当前节点 ID
	Nodes        []string // 静态节点列表
	ShardCount   int      // 逻辑分片数量，0 取默认 256，负数报错
	NodeVirtuals int      // 每节点虚拟节点数量，0 取默认 1000，负数报错
}

// Sharder 逻辑分片器：taskID → Shard → Master。
// 构造完成后内部状态不可变，可安全并发读取。
type Sharder struct {
	nodeID       string
	shardCount   int
	nodeVirtuals int
	ring         *Ring
	owned        map[int]bool // 当前节点负责的 shard 集合（缓存）
	ownedList    []int        // 当前节点负责的 shard 列表（升序）
}

// NewSharder 根据配置创建分片器，并校验配置合法性。
// 配置错误会明确返回 error，不会静默使用错误默认值。
func NewSharder(cfg Config) (*Sharder, error) {
	if cfg.NodeID == "" {
		return nil, fmt.Errorf("shard: nodeid must not be empty")
	}
	if len(cfg.Nodes) == 0 {
		return nil, fmt.Errorf("shard: nodes must not be empty")
	}
	if cfg.ShardCount < 0 {
		return nil, fmt.Errorf("shard: shardcount must be >= 0, got %d", cfg.ShardCount)
	}
	if cfg.NodeVirtuals < 0 {
		return nil, fmt.Errorf("shard: nodevirtuals must be >= 0, got %d", cfg.NodeVirtuals)
	}

	shardCount := cfg.ShardCount
	if shardCount == 0 {
		shardCount = defaultShardCount
	}
	nodeVirtuals := cfg.NodeVirtuals
	if nodeVirtuals == 0 {
		nodeVirtuals = defaultNodeVirtuals
	}

	// 节点去重校验，并确认当前 nodeid 存在于节点列表中。
	seen := make(map[string]struct{}, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		if n == "" {
			return nil, fmt.Errorf("shard: nodes contains empty node id")
		}
		if _, dup := seen[n]; dup {
			return nil, fmt.Errorf("shard: duplicate node id %q", n)
		}
		seen[n] = struct{}{}
	}
	if _, ok := seen[cfg.NodeID]; !ok {
		return nil, fmt.Errorf("shard: nodeid %q not in nodes", cfg.NodeID)
	}

	ring := NewRing(nodeVirtuals)
	for _, n := range cfg.Nodes {
		ring.Add(n)
	}

	s := &Sharder{
		nodeID:       cfg.NodeID,
		shardCount:   shardCount,
		nodeVirtuals: nodeVirtuals,
		ring:         ring,
	}
	s.rebuildOwned()
	return s, nil
}

// NodeID 返回当前节点 ID。
func (s *Sharder) NodeID() string { return s.nodeID }

// ShardOf 计算 taskID 所属的逻辑 Shard。相同 taskID 恒映射相同 Shard。
func (s *Sharder) ShardOf(taskID string) int {
	hash := crc32.ChecksumIEEE([]byte(taskID))
	return int(hash % uint32(s.shardCount))
}

// OwnerOf 返回 shardID 的负责节点。shardID 越界时返回 false。
func (s *Sharder) OwnerOf(shardID int) (string, bool) {
	if shardID < 0 || shardID >= s.shardCount {
		return "", false
	}
	return s.ring.Get(shardKey(shardID))
}

// IsOwnedShard 判断 shardID 是否属于当前节点。
func (s *Sharder) IsOwnedShard(shardID int) bool {
	return s.owned[shardID]
}

// OwnedShards 返回当前节点负责的 shard 列表（升序）。
func (s *Sharder) OwnedShards() []int {
	out := make([]int, len(s.ownedList))
	copy(out, s.ownedList)
	return out
}

// rebuildOwned 重建当前节点负责的 shard 集合（升序缓存）。
func (s *Sharder) rebuildOwned() {
	s.owned = make(map[int]bool, s.shardCount)
	s.ownedList = make([]int, 0)
	for i := 0; i < s.shardCount; i++ {
		if owner, ok := s.OwnerOf(i); ok && owner == s.nodeID {
			s.owned[i] = true
			s.ownedList = append(s.ownedList, i)
		}
	}
}

// shardKey 返回 shardID 在一致性哈希环上的 key。
func shardKey(shardID int) string {
	return "shard:" + strconv.Itoa(shardID)
}

// Migration 单个 Shard 的归属迁移记录。
type Migration struct {
	Shard int
	From  string
	To    string
}

// DiffResult 节点列表变化前后的 Shard 归属差异（纯计算，不执行迁移）。
type DiffResult struct {
	OldOwners  map[int]string // 变化前每个 shard 的归属
	NewOwners  map[int]string // 变化后每个 shard 的归属
	Migrations []Migration    // 发生归属变化的 shard（升序）
	Acquired   []int          // 当前节点新接管的 shard（升序）
	Released   []int          // 当前节点释放的 shard（升序）
}

// DiffShards 计算节点列表由 oldNodes 变为 newNodes 后的 Shard 归属差异。
// 只做纯计算，不修改当前 Sharder 的状态，也不执行任何实际迁移/接管。
func (s *Sharder) DiffShards(oldNodes, newNodes []string) DiffResult {
	oldRing := NewRing(s.nodeVirtuals)
	for _, n := range oldNodes {
		oldRing.Add(n)
	}
	newRing := NewRing(s.nodeVirtuals)
	for _, n := range newNodes {
		newRing.Add(n)
	}

	res := DiffResult{
		OldOwners: make(map[int]string, s.shardCount),
		NewOwners: make(map[int]string, s.shardCount),
	}
	for i := 0; i < s.shardCount; i++ {
		oldOwner, _ := oldRing.Get(shardKey(i))
		newOwner, _ := newRing.Get(shardKey(i))
		res.OldOwners[i] = oldOwner
		res.NewOwners[i] = newOwner
		if oldOwner != newOwner {
			res.Migrations = append(res.Migrations, Migration{Shard: i, From: oldOwner, To: newOwner})
		}
		if oldOwner == s.nodeID && newOwner != s.nodeID {
			res.Released = append(res.Released, i)
		}
		if oldOwner != s.nodeID && newOwner == s.nodeID {
			res.Acquired = append(res.Acquired, i)
		}
	}
	return res
}
