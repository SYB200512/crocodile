package schedule

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/schedule/cluster"
)

func loadCoreConfForTest(t *testing.T, content string) {
	t.Helper()
	old := config.CoreConf
	path := filepath.Join(t.TempDir(), "core.toml")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("write core.toml failed: %v", err)
	}
	// 置 nil 触发全新分配，避免 toml 在当前用例中复用上一用例的结构体字段。
	config.CoreConf = nil
	config.Init(path)
	t.Cleanup(func() { config.CoreConf = old })
}

func validEtcdToml() string {
	return `
[schedule]
nodeid = "node-1"
nodes = []
shardcount = 256
nodevirtuals = 100

[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
keyprefix = "/crocodile"
`
}

func TestValidateEtcdConfig(t *testing.T) {
	loadCoreConfForTest(t, validEtcdToml())
	if err := validateEtcdConfig(); err != nil {
		t.Fatalf("valid config should pass: %v", err)
	}

	cases := []struct {
		name    string
		content string
		wantSub string
	}{
		{
			name: "empty nodeid",
			content: `
[schedule]
nodeid = ""
nodes = []
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
`,
			wantSub: "nodeid",
		},
		{
			name: "static nodes not empty",
			content: `
[schedule]
nodeid = "node-1"
nodes = ["node-1"]
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
`,
			wantSub: "nodes must be empty",
		},
		{
			name: "empty endpoints",
			content: `
[schedule]
nodeid = "node-1"
nodes = []
[schedule.etcd]
enable = true
endpoints = []
dialtimeout = "5s"
leasettl = "10s"
`,
			wantSub: "endpoints",
		},
		{
			name: "blank endpoint entry",
			content: `
[schedule]
nodeid = "node-1"
nodes = []
[schedule.etcd]
enable = true
endpoints = [""]
dialtimeout = "5s"
leasettl = "10s"
`,
			wantSub: "empty address",
		},
		{
			name: "lease ttl too small",
			content: `
[schedule]
nodeid = "node-1"
nodes = []
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "1s"
`,
			wantSub: "leasettl",
		},
		{
			name: "negative lease ttl",
			content: `
[schedule]
nodeid = "node-1"
nodes = []
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "-1s"
`,
			wantSub: "leasettl",
		},
		{
			name: "negative dial timeout",
			content: `
[schedule]
nodeid = "node-1"
nodes = []
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "-1s"
leasettl = "10s"
`,
			wantSub: "dialtimeout",
		},
		{
			name: "negative shardcount",
			content: `
[schedule]
nodeid = "node-1"
nodes = []
shardcount = -1
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
`,
			wantSub: "shardcount",
		},
		{
			name: "negative nodevirtuals",
			content: `
[schedule]
nodeid = "node-1"
nodes = []
nodevirtuals = -1
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
`,
			wantSub: "nodevirtuals",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			loadCoreConfForTest(t, tc.content)
			err := validateEtcdConfig()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantSub)) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantSub)
			}
		})
	}
}

// TestInit2EtcdFailFast 验证 etcd 配置非法时 Init2 在连接 Redis/回退静态模式前直接报错。
func TestInit2EtcdFailFast(t *testing.T) {
	loadCoreConfForTest(t, `
[schedule]
nodeid = ""
nodes = []
[schedule.etcd]
enable = true
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
`)
	err := Init2()
	if err == nil {
		t.Fatalf("Init2 must fail fast on invalid etcd config")
	}
	if !strings.Contains(err.Error(), "schedule.etcd") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestEtcdCoordinatorFailFast 验证 etcd 不可用时不会静默降级，直接返回错误。
func TestEtcdCoordinatorFailFast(t *testing.T) {
	_, err := cluster.NewEtcdCoordinator(cluster.Config{
		Endpoints:   []string{"127.0.0.1:1"},
		DialTimeout: 200,
		LeaseTTL:    3000,
		KeyPrefix:   "/crocodile-test",
	})
	if err == nil {
		t.Fatalf("expected error when etcd is unreachable")
	}
}
