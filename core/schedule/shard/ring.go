// Package shard 实现任务逻辑分片与 Master 一致性哈希分配。
//
// 两级分片：
//   - 第一级：taskID → 逻辑 Shard，使用 CRC32 取模（Sharder.ShardOf）。
//   - 第二级：ShardID → Master，使用一致性哈希环（Ring）。
package shard

import (
	"hash/crc32"
	"sort"
	"strconv"
)

// VirtualNode 一致性哈希环上的虚拟节点。
// Name 为虚拟节点名（如 "master-1-7"），Node 为真实节点 ID（如 "master-1"）。
type VirtualNode struct {
	Hash uint32 //虚拟节点的哈希值，用于在一致性哈希环上定位
	Name string //虚拟节点的名称，用于在日志中标识
	Node string //真实节点的ID，用于在一致性哈希环上定位
}

// Ring 一致性哈希环，用于将 ShardID 映射到负责的 Master。
// 使用 CRC32 计算位置，内部以有序切片保存虚拟节点并二分查找，保证确定性。
type Ring struct {
	virtuals int           //每个真实节点的虚拟节点数量，用于平衡负载
	nodes    []VirtualNode //保存所有虚拟节点的有序切片，按哈希值升序排序，用于二分查找
}

// NewRing 创建一致性哈希环。virtuals 为每个真实节点的虚拟节点数量，<=0 时取 1。
func NewRing(virtuals int) *Ring {
	if virtuals <= 0 {
		virtuals = 1
	}
	return &Ring{virtuals: virtuals}
}

// Add 添加一个真实节点，并生成 virtuals 个虚拟节点。
func (r *Ring) Add(node string) {
	for i := 0; i < r.virtuals; i++ {
		name := virtualName(node, i)
		r.nodes = append(r.nodes, VirtualNode{
			Hash: crc32.ChecksumIEEE([]byte(name)),
			Name: name,
			Node: node,
		})
	}
	//添加虚拟节点后，按哈希值升序排序
	r.sort()
}

// Remove 删除一个真实节点的所有虚拟节点。
func (r *Ring) Remove(node string) {
	kept := r.nodes[:0]
	for _, v := range r.nodes {
		if v.Node != node {
			kept = append(kept, v)
		}
	}
	r.nodes = kept
	r.sort()
}

// Get 返回 key 顺时针命中的真实节点 ID。环为空时返回 false。
// key 的哈希值确定后，在有序切片中二分查找第一个 Hash >= 目标哈希 的虚拟节点；
// 不存在则回绕到环上第一个虚拟节点。哈希碰撞时排序以 Name 打破平局，保证确定性。
func (r *Ring) Get(key string) (string, bool) {
	if len(r.nodes) == 0 {
		return "", false
	}
	//计算 key 的哈希值，用于在一致性哈希环上定位
	hash := crc32.ChecksumIEEE([]byte(key))
	//2：二分查找第一个 Hash >= 目标哈希 的虚拟节点
	idx := sort.Search(len(r.nodes), func(i int) bool {
		return r.nodes[i].Hash >= hash
	})
	if idx == len(r.nodes) {
		idx = 0
	}
	//3：返回顺时针命中的真实节点 ID
	return r.nodes[idx].Node, true
}

// Nodes 返回环上出现的去重后的真实节点 ID，按字典序升序。
func (r *Ring) Nodes() []string {
	seen := make(map[string]struct{}, len(r.nodes))
	for _, v := range r.nodes {
		seen[v.Node] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// sort 按 (Hash, Name) 升序排序：先比较哈希值，再比较虚拟节点名称。
func (r *Ring) sort() {
	sort.Slice(r.nodes, func(i, j int) bool {
		if r.nodes[i].Hash != r.nodes[j].Hash {
			return r.nodes[i].Hash < r.nodes[j].Hash
		}
		return r.nodes[i].Name < r.nodes[j].Name
	})
}

// virtualName 生成虚拟节点名，如 node="master-1"、i=7 得到 "master-1-7"。
func virtualName(node string, i int) string {
	return node + "-" + strconv.Itoa(i)
}
