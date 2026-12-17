package shard

import (
	"hash/crc32"
	"math"
	"strconv"
	"testing"
)

// ---- Ring 一致性哈希环测试 ----

func TestRingVirtualNodes(t *testing.T) {
	r := NewRing(100)
	r.Add("master-1")
	if len(r.nodes) != 100 {
		t.Fatalf("virtual node count = %d, want 100", len(r.nodes))
	}
	seen := map[string]bool{}
	for _, v := range r.nodes {
		if v.Node != "master-1" {
			t.Fatalf("virtual node should map to master-1, got %s", v.Node)
		}
		seen[v.Name] = true
	}
	if len(seen) != 100 {
		t.Fatalf("expected 100 unique virtual node names, got %d", len(seen))
	}
	// 虚拟节点名应为 master-1-0 .. master-1-99。
	for i := 0; i < 100; i++ {
		if !seen[virtualName("master-1", i)] {
			t.Fatalf("missing virtual node name %s", virtualName("master-1", i))
		}
	}
}

func TestRingSortedByHashThenName(t *testing.T) {
	r := NewRing(100)
	r.Add("master-2")
	r.Add("master-1")
	for i := 1; i < len(r.nodes); i++ {
		prev, cur := r.nodes[i-1], r.nodes[i]
		if prev.Hash > cur.Hash {
			t.Fatalf("ring not sorted by hash at %d", i)
		}
		if prev.Hash == cur.Hash && prev.Name >= cur.Name {
			t.Fatalf("ring not deterministic on hash collision at %d", i)
		}
	}
}

func TestRingCollisionDeterministic(t *testing.T) {
	r := NewRing(1)
	// 手动构造相同 Hash、不同 Name 的虚拟节点，验证排序以 Name 打破平局。
	r.nodes = []VirtualNode{
		{Hash: 42, Name: "b", Node: "n1"},
		{Hash: 42, Name: "a", Node: "n2"},
		{Hash: 1, Name: "c", Node: "n3"},
	}
	r.sort()
	if r.nodes[0].Hash != 1 || r.nodes[0].Name != "c" {
		t.Fatalf("unexpected first node: %+v", r.nodes[0])
	}
	if r.nodes[1].Name != "a" || r.nodes[2].Name != "b" {
		t.Fatalf("collision order wrong: %+v %+v", r.nodes[1], r.nodes[2])
	}
}

func TestRingGetClockwiseAndWrap(t *testing.T) {
	r := NewRing(10)
	r.Add("master-1")
	r.Add("master-2")
	r.Add("master-3")

	// 确定性：相同 key 多次结果一致。
	n1, _ := r.Get("shard:100")
	for i := 0; i < 10; i++ {
		if n2, _ := r.Get("shard:100"); n2 != n1 {
			t.Fatalf("Get not deterministic")
		}
	}

	// 顺时针查找 + 回绕不变量：对任意 key，应命中「第一个 Hash >= key 哈希」的虚拟节点，
	// 若不存在则回绕到环上第一个虚拟节点。用线性扫描独立验证二分查找结果。
	for _, key := range []string{"shard:0", "shard:1", "shard:255", "x", "k1", "k2", ""} {
		kh := crc32.ChecksumIEEE([]byte(key))
		expected := ""
		for _, v := range r.nodes {
			if v.Hash >= kh {
				expected = v.Node
				break
			}
		}
		if expected == "" {
			expected = r.nodes[0].Node // 回绕
		}
		node, ok := r.Get(key)
		if !ok {
			t.Fatalf("Get(%q) should succeed", key)
		}
		if node != expected {
			t.Fatalf("Get(%q) = %q, want %q (key hash=%d)", key, node, expected, kh)
		}
	}
}

func TestRingEmpty(t *testing.T) {
	r := NewRing(10)
	if _, ok := r.Get("x"); ok {
		t.Fatalf("Get on empty ring should return false")
	}
	if got := r.Nodes(); len(got) != 0 {
		t.Fatalf("Nodes() on empty ring = %v", got)
	}
}

func TestRingRemove(t *testing.T) {
	r := NewRing(10)
	r.Add("master-1")
	r.Add("master-2")
	r.Remove("master-1")
	for _, v := range r.nodes {
		if v.Node == "master-1" {
			t.Fatalf("master-1 virtual node still present after Remove")
		}
	}
	got := r.Nodes()
	if len(got) != 1 || got[0] != "master-2" {
		t.Fatalf("Nodes() = %v, want [master-2]", got)
	}
}

func TestRingNodesSortedUnique(t *testing.T) {
	r := NewRing(3)
	r.Add("master-2")
	r.Add("master-1")
	got := r.Nodes()
	if len(got) != 2 || got[0] != "master-1" || got[1] != "master-2" {
		t.Fatalf("Nodes() = %v", got)
	}
}

// ---- Sharder 分片器测试 ----

func TestShardOfStable(t *testing.T) {
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: []string{"master-1"}})
	if err != nil {
		t.Fatal(err)
	}
	a := s.ShardOf("task-1")
	for i := 0; i < 100; i++ {
		if s.ShardOf("task-1") != a {
			t.Fatalf("ShardOf not stable")
		}
	}
}

func TestShardOfRange(t *testing.T) {
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: []string{"master-1"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "task-123", "\u4efb\u52a1", ""} {
		sh := s.ShardOf(id)
		if sh < 0 || sh >= 256 {
			t.Fatalf("ShardOf(%q) = %d, out of [0,256)", id, sh)
		}
	}
}

func TestShardOfDeterministicAcrossSharders(t *testing.T) {
	nodes := []string{"master-1", "master-2", "master-3"}
	var sharders []*Sharder
	for _, n := range nodes {
		s, err := NewSharder(Config{NodeID: n, Nodes: nodes})
		if err != nil {
			t.Fatal(err)
		}
		sharders = append(sharders, s)
	}
	ids := []string{"t1", "t2", "t3", "task-x", "task-y", "z", ""}
	for _, id := range ids {
		base := sharders[0].ShardOf(id)
		for _, s := range sharders[1:] {
			if s.ShardOf(id) != base {
				t.Fatalf("ShardOf(%q) differs across sharders", id)
			}
		}
	}
}

func TestSingleNodeOwnsAll(t *testing.T) {
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: []string{"master-1"}, ShardCount: 256})
	if err != nil {
		t.Fatal(err)
	}
	owned := s.OwnedShards()
	if len(owned) != 256 {
		t.Fatalf("single node should own 256 shards, got %d", len(owned))
	}
	for i := 0; i < 256; i++ {
		if !s.IsOwnedShard(i) {
			t.Fatalf("shard %d should be owned", i)
		}
	}
}

func TestOwnerOfValidAndComplete(t *testing.T) {
	nodes := []string{"master-1", "master-2", "master-3"}
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: nodes, ShardCount: 256})
	if err != nil {
		t.Fatal(err)
	}
	valid := map[string]bool{"master-1": true, "master-2": true, "master-3": true}
	ownerCount := map[string]int{}
	for i := 0; i < 256; i++ {
		owner, ok := s.OwnerOf(i)
		if !ok {
			t.Fatalf("OwnerOf(%d) should succeed", i)
		}
		if !valid[owner] {
			t.Fatalf("OwnerOf(%d) = %q, not a real node", i, owner)
		}
		ownerCount[owner]++
	}
	for _, n := range nodes {
		if ownerCount[n] == 0 {
			t.Fatalf("node %s owns no shard", n)
		}
	}
	if _, ok := s.OwnerOf(-1); ok {
		t.Fatalf("OwnerOf(-1) should fail")
	}
	if _, ok := s.OwnerOf(256); ok {
		t.Fatalf("OwnerOf(256) should fail")
	}
}

func TestOwnedShardsSortedAndMatch(t *testing.T) {
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: []string{"master-1", "master-2"}, ShardCount: 256})
	if err != nil {
		t.Fatal(err)
	}
	owned := s.OwnedShards()
	for i := 1; i < len(owned); i++ {
		if owned[i] <= owned[i-1] {
			t.Fatalf("OwnedShards not sorted")
		}
	}
	for _, sh := range owned {
		if !s.IsOwnedShard(sh) {
			t.Fatalf("IsOwnedShard(%d) should be true", sh)
		}
	}
	count := 0
	for i := 0; i < 256; i++ {
		if s.IsOwnedShard(i) {
			count++
		}
	}
	if count != len(owned) {
		t.Fatalf("IsOwnedShard count %d != OwnedShards len %d", count, len(owned))
	}
}

func TestNewSharderValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{"empty nodeid and nodes", Config{NodeID: "", Nodes: nil}},
		{"empty nodeid with nodes", Config{NodeID: "", Nodes: []string{"master-1"}}},
		{"empty nodes with nodeid", Config{NodeID: "master-1", Nodes: nil}},
		{"nodeid not in nodes", Config{NodeID: "master-9", Nodes: []string{"master-1", "master-2"}}},
		{"duplicate nodes", Config{NodeID: "master-1", Nodes: []string{"master-1", "master-1"}}},
		{"empty node id in list", Config{NodeID: "master-1", Nodes: []string{"master-1", ""}}},
		{"negative shardcount", Config{NodeID: "master-1", Nodes: []string{"master-1"}, ShardCount: -1}},
		{"negative nodevirtuals", Config{NodeID: "master-1", Nodes: []string{"master-1"}, NodeVirtuals: -1}},
	}
	for _, c := range cases {
		if _, err := NewSharder(c.cfg); err == nil {
			t.Fatalf("%s: expected error, got nil", c.name)
		}
	}
}

func TestSharderDefaults(t *testing.T) {
	// 0 表示未配置，shardcount 取默认 256，nodevirtuals 取默认 1000。
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: []string{"master-1"}, ShardCount: 0, NodeVirtuals: 0})
	if err != nil {
		t.Fatal(err)
	}
	if s.shardCount != 256 {
		t.Fatalf("default shardCount = %d, want 256", s.shardCount)
	}
	if s.nodeVirtuals != 1000 {
		t.Fatalf("default nodeVirtuals = %d, want 1000", s.nodeVirtuals)
	}
}

// ---- 负载均衡测试 ----

// nodesOf 生成 1 起始编号的节点列表，如 ["master-1", "master-2", ...]。
func nodesOf(m int) []string {
	nodes := make([]string, m)
	for i := range nodes {
		nodes[i] = "master-" + strconv.Itoa(i+1)
	}
	return nodes
}

// loadStats 返回一组 Shard 数量的最小值、最大值、均值、总体标准差与变异系数 CV。
func loadStats(counts []int) (min, max int, mean, std, cv float64) {
	min, max = counts[0], counts[0]
	total := 0
	for _, c := range counts {
		total += c
		if c < min {
			min = c
		}
		if c > max {
			max = c
		}
	}
	mean = float64(total) / float64(len(counts))
	var ss float64
	for _, c := range counts {
		ss += (float64(c) - mean) * (float64(c) - mean)
	}
	std = math.Sqrt(ss / float64(len(counts)))
	cv = std / mean
	return
}

// TestLoadBalanceMatrix 对多组 Master 数与虚拟节点数组合统计分片分布。
// 结果确定性由 CRC32 保证（相同输入 → 相同输出），本测试验证正确性不变量
// 与宽松均衡性阈值，实际分布通过日志输出。
func TestLoadBalanceMatrix(t *testing.T) {
	masterCounts := []int{2, 3, 5, 10}
	virtualCounts := []int{100, 300, 1000}
	for _, mc := range masterCounts {
		nodes := nodesOf(mc)
		idx := make(map[string]int, mc)
		for i, n := range nodes {
			idx[n] = i
		}
		for _, vc := range virtualCounts {
			s, err := NewSharder(Config{NodeID: nodes[0], Nodes: nodes, ShardCount: 256, NodeVirtuals: vc})
			if err != nil {
				t.Fatal(err)
			}
			counts := make([]int, mc)
			for i := 0; i < 256; i++ {
				owner, ok := s.OwnerOf(i)
				if !ok {
					t.Fatalf("OwnerOf(%d) failed", i)
				}
				counts[idx[owner]]++
			}
			min, max, mean, std, cv := loadStats(counts)
			t.Logf("masters=%2d virtuals=%4d: %v | min=%d max=%d mean=%.1f std=%.1f cv=%.3f",
				mc, vc, counts, min, max, mean, std, cv)

			// 正确性不变量：无遗漏、无重复、无节点饥饿。
			total := 0
			for _, c := range counts {
				total += c
			}
			if total != 256 {
				t.Fatalf("masters=%d virtuals=%d: total=%d, want 256", mc, vc, total)
			}
			if min < 1 {
				t.Fatalf("masters=%d virtuals=%d: a master owns no shard", mc, vc)
			}
			// 均衡性阈值：CRC32 一致性哈希在低虚拟节点数下存在固有波动，
			// 用 CV 作为宽松下限（当前实测最差约 0.559，出现在 10 master × 100 虚拟节点）。
			if cv >= 0.6 {
				t.Fatalf("masters=%d virtuals=%d: cv=%.3f too unbalanced", mc, vc, cv)
			}
		}
	}
}

// ---- 节点增删迁移测试 ----

// TestAddNodeMigration 验证新增节点时：原有 Master 之间不迁移、新节点获得数量接近理论预期。
func TestAddNodeMigration(t *testing.T) {
	cases := []struct {
		name string
		oldN int
		newN int
	}{
		{"2->3", 2, 3},
		{"3->4", 3, 4},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			oldNodes := nodesOf(c.oldN)
			newNodes := nodesOf(c.newN)
			added := newNodes[c.newN-1] // 最后一个是新增节点
			s, err := NewSharder(Config{NodeID: oldNodes[0], Nodes: newNodes, ShardCount: 256, NodeVirtuals: 1000})
			if err != nil {
				t.Fatal(err)
			}
			diff := s.DiffShards(oldNodes, newNodes)

			addedCount := 0
			for _, m := range diff.Migrations {
				if m.From == m.To {
					t.Fatalf("migration with equal from/to: %+v", m)
				}
				// 新增节点只会「抢占」shard，不会在既有节点间迁移。
				if m.To != added {
					t.Fatalf("adding node should only migrate to new node, got %+v", m)
				}
				addedCount++
			}
			// 新节点获得数量应接近理论预期 256/newN（±20%）。
			expected := 256.0 / float64(c.newN)
			lo, hi := expected*0.8, expected*1.2
			t.Logf("%s: new node gets %d shards (theoretical %.1f, range [%.0f, %.0f])",
				c.name, addedCount, expected, lo, hi)
			if float64(addedCount) < lo || float64(addedCount) > hi {
				t.Fatalf("%s: new node shards %d out of expected range [%.0f, %.0f]", c.name, addedCount, lo, hi)
			}
		})
	}
}

// TestRemoveNodeMigration 验证删除节点后，其 Shard 重新分配给剩余 Master，且剩余 Master 之间不迁移。
func TestRemoveNodeMigration(t *testing.T) {
	oldNodes := nodesOf(3)
	newNodes := nodesOf(2)
	removed := oldNodes[2] // master-3
	remaining := map[string]bool{oldNodes[0]: true, oldNodes[1]: true}
	s, err := NewSharder(Config{NodeID: oldNodes[0], Nodes: oldNodes, ShardCount: 256, NodeVirtuals: 1000})
	if err != nil {
		t.Fatal(err)
	}
	diff := s.DiffShards(oldNodes, newNodes)

	removedCount := 0
	for _, m := range diff.Migrations {
		if m.From != removed {
			t.Fatalf("removing node should only migrate from removed node, got %+v", m)
		}
		if !remaining[m.To] {
			t.Fatalf("migrated to unknown node: %+v", m)
		}
		removedCount++
	}
	// 被删除节点原有 Shard 数量应接近理论预期 256/3（±20%）。
	expected := 256.0 / 3.0
	lo, hi := expected*0.8, expected*1.2
	t.Logf("removed node had %d shards (theoretical %.1f, range [%.0f, %.0f])",
		removedCount, expected, lo, hi)
	if float64(removedCount) < lo || float64(removedCount) > hi {
		t.Fatalf("removed node shards %d out of expected range [%.0f, %.0f]", removedCount, lo, hi)
	}
}

// ---- DiffShards 测试 ----

func TestDiffSameNodesNoMigration(t *testing.T) {
	nodes := []string{"master-1", "master-2", "master-3"}
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: nodes, ShardCount: 256, NodeVirtuals: 100})
	if err != nil {
		t.Fatal(err)
	}
	diff := s.DiffShards(nodes, nodes)
	if len(diff.Migrations) != 0 {
		t.Fatalf("same nodes should not migrate, got %d", len(diff.Migrations))
	}
	if len(diff.Acquired) != 0 || len(diff.Released) != 0 {
		t.Fatalf("same nodes should not acquire/release")
	}
}

func TestDiffCompleteCoverage(t *testing.T) {
	oldNodes := []string{"master-1", "master-2", "master-3"}
	newNodes := []string{"master-1", "master-2", "master-3", "master-4"}
	s, err := NewSharder(Config{NodeID: "master-1", Nodes: oldNodes, ShardCount: 256, NodeVirtuals: 100})
	if err != nil {
		t.Fatal(err)
	}
	diff := s.DiffShards(oldNodes, newNodes)
	if len(diff.OldOwners) != 256 || len(diff.NewOwners) != 256 {
		t.Fatalf("ownership maps incomplete: old=%d new=%d", len(diff.OldOwners), len(diff.NewOwners))
	}
	migrated := map[int]bool{}
	for _, m := range diff.Migrations {
		migrated[m.Shard] = true
	}
	for i := 0; i < 256; i++ {
		if migrated[i] {
			continue
		}
		if diff.OldOwners[i] != diff.NewOwners[i] {
			t.Fatalf("shard %d unchanged but owners differ", i)
		}
	}
}

func TestDiffAcquireReleaseDisjoint(t *testing.T) {
	oldNodes := []string{"master-1", "master-2"}
	newNodes := []string{"master-1", "master-2", "master-3"}
	// 当前节点为 master-2，验证其 acquire/release 视角。
	s, err := NewSharder(Config{NodeID: "master-2", Nodes: newNodes, ShardCount: 256, NodeVirtuals: 100})
	if err != nil {
		t.Fatal(err)
	}
	diff := s.DiffShards(oldNodes, newNodes)

	acquired := map[int]bool{}
	for _, sh := range diff.Acquired {
		if acquired[sh] {
			t.Fatalf("duplicate acquired shard %d", sh)
		}
		acquired[sh] = true
	}
	released := map[int]bool{}
	for _, sh := range diff.Released {
		if released[sh] {
			t.Fatalf("duplicate released shard %d", sh)
		}
		released[sh] = true
		if acquired[sh] {
			t.Fatalf("shard %d both acquired and released", sh)
		}
	}
	// acquired/released 与迁移记录中涉及 master-2 的部分一一对应。
	for _, m := range diff.Migrations {
		if m.From == "master-2" && !released[m.Shard] {
			t.Fatalf("shard %d migrated from master-2 but not in released", m.Shard)
		}
		if m.To == "master-2" && !acquired[m.Shard] {
			t.Fatalf("shard %d migrated to master-2 but not in acquired", m.Shard)
		}
	}
}
