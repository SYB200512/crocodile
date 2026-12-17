package schedule

import (
	"strconv"
	"testing"

	"github.com/labulaka521/crocodile/core/schedule/shard"
)

// newShardSchedule 构造带分片器的调度核心（不依赖 Redis/MySQL），用于分片集成测试。
func newShardSchedule(nodeID string, nodes []string) *cacheSchedule2 {
	s := newTestSchedule()
	sharder, err := shard.NewSharder(shard.Config{
		NodeID:       nodeID,
		Nodes:        nodes,
		ShardCount:   256,
		NodeVirtuals: 100,
	})
	if err != nil {
		panic(err)
	}
	s.sharder = sharder
	s.nodeID = nodeID
	return s
}

// TestShardOwnershipNoOverlapAndCoverage 验证：
//   - 每个 Master 只加载自己负责的任务；
//   - 不同 Master 的任务集合无重复；
//   - 所有 Master 任务集合合并后覆盖全部任务；
//   - 非归属任务不会进入当前节点时间轮。
func TestShardOwnershipNoOverlapAndCoverage(t *testing.T) {
	nodes := []string{"master-1", "master-2", "master-3"}
	scheds := make(map[string]*cacheSchedule2, len(nodes))
	for _, n := range nodes {
		scheds[n] = newShardSchedule(n, nodes)
		defer scheds[n].Shutdown()
	}

	const taskCount = 300
	allIDs := make([]string, 0, taskCount)
	ownerByID := make(map[string]string, taskCount)

	for i := 0; i < taskCount; i++ {
		id := "task-" + strconv.Itoa(i)
		allIDs = append(allIDs, id)
		ownerByID[id] = ""
		// 模拟 Init2 加载循环：每个 Master 只 addtask 自己负责的任务。
		for _, n := range nodes {
			s := scheds[n]
			if s.isOwnedShard(id) {
				s.addtask(id, id, testCron, nil, true)
			}
		}
	}

	// 无重复 + 覆盖全部
	for _, n := range nodes {
		s := scheds[n]
		for id := range s.ts {
			if prev := ownerByID[id]; prev != "" {
				t.Fatalf("task %s loaded by both %s and %s", id, prev, n)
			}
			ownerByID[id] = n
		}
	}
	for _, id := range allIDs {
		if ownerByID[id] == "" {
			t.Fatalf("task %s not loaded by any master", id)
		}
	}

	// 非归属任务不进时间轮，且时间轮大小与缓存一致。
	for _, n := range nodes {
		s := scheds[n]
		if s.tw.Size() != len(s.ts) {
			t.Fatalf("%s: wheel size %d != cache size %d", n, s.tw.Size(), len(s.ts))
		}
		for id := range s.ts {
			if !s.isOwnedShard(id) {
				t.Fatalf("%s loaded non-owned task %s", n, id)
			}
		}
	}
}

// TestPubSubEventOwnership 验证新增/修改/删除事件仅由负责该 Shard 的 Master 处理。
func TestPubSubEventOwnership(t *testing.T) {
	nodes := []string{"master-1", "master-2", "master-3"}
	scheds := make(map[string]*cacheSchedule2, len(nodes))
	for _, n := range nodes {
		scheds[n] = newShardSchedule(n, nodes)
		defer scheds[n].Shutdown()
	}
	for i := 0; i < 200; i++ {
		id := "task-" + strconv.Itoa(i)
		handlers := 0
		for _, n := range nodes {
			if scheds[n].isOwnedShard(id) {
				handlers++
			}
		}
		if handlers != 1 {
			t.Fatalf("task %s handled by %d masters, want exactly 1", id, handlers)
		}
	}
}

// TestNilSharderLoadsAll 验证未启用分片（sharder 为 nil）时加载全部任务。
func TestNilSharderLoadsAll(t *testing.T) {
	s := newTestSchedule()
	defer s.Shutdown()
	const n = 50
	for i := 0; i < n; i++ {
		id := "task-" + strconv.Itoa(i)
		if !s.isOwnedShard(id) {
			t.Fatalf("nil sharder should own all tasks, but %s filtered", id)
		}
		s.addtask(id, id, testCron, nil, true)
	}
	if len(s.ts) != n {
		t.Fatalf("want %d tasks loaded, got %d", n, len(s.ts))
	}
	if s.tw.Size() != n {
		t.Fatalf("wheel size = %d, want %d", s.tw.Size(), n)
	}
}

// TestNewSharderFromConfig 验证分片配置的错误处理：
// 配置错误必须返回 error，绝不静默退化为 nil（全量加载）；仅单节点兼容模式允许 nil。
func TestNewSharderFromConfig(t *testing.T) {
	cases := []struct {
		name     string
		nodeID   string
		nodes    []string
		shardCnt int
		virtuals int
		wantErr  bool
		wantNil  bool
	}{
		{"single node compatible (both empty)", "", nil, 0, 0, false, true},
		{"single node compatible (empty nodeid+nodes)", "", nil, 256, 1000, false, true},
		{"nodeid empty nodes non-empty", "", []string{"master-1"}, 256, 1000, true, false},
		{"nodeid not in nodes", "master-9", []string{"master-1", "master-2"}, 256, 1000, true, false},
		{"nodeid present nodes empty", "master-1", nil, 256, 1000, true, false},
		{"duplicate nodes", "master-1", []string{"master-1", "master-1"}, 256, 1000, true, false},
		{"negative shardcount", "master-1", []string{"master-1"}, -1, 1000, true, false},
		{"negative nodevirtuals", "master-1", []string{"master-1"}, 256, -5, true, false},
		{"valid multi-node", "master-1", []string{"master-1", "master-2"}, 256, 1000, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, err := newSharderFromConfig(c.nodeID, c.nodes, c.shardCnt, c.virtuals)
			if c.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if c.wantNil != (s == nil) {
				t.Fatalf("wantNil=%v but sharder is nil=%v", c.wantNil, s == nil)
			}
		})
	}
}
