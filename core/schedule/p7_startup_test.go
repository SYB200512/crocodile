package schedule

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/core/config"
)

const p7ValidServerTOML = `
secrettoken = "p7-production-secret"

[server]
port = 8080
maxhttptime = "10s"

[server.db]
drivename = "mysql"
dsn = "root:crocodile@tcp(127.0.0.1:3306)/crocodile?parseTime=true"
maxidle = 2
maxconn = 5
maxquerytime = "5s"

[server.redis]
addr = "127.0.0.1:6379"

[schedule]
nodeid = "master-1"
nodes = ["master-1"]
shardcount = 256
nodevirtuals = 100
disablenewexecution = false
legacyexecutionpath = false

[schedule.etcd]
enable = false
endpoints = ["127.0.0.1:2379"]
dialtimeout = "5s"
leasettl = "10s"
keyprefix = "/crocodile"
`

func p7DurableSpoolDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("os.Getwd() error = %v", err)
	}
	dir, err := os.MkdirTemp(wd, ".p7-spool-")
	if err != nil {
		t.Fatalf("MkdirTemp(workspace) error = %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "worker-results")
}

func p7WorkerTOML(spoolDir string) string {
	return fmt.Sprintf(`
[client]
port = 8091
serveraddrs = ["127.0.0.1:8080"]
workerid = "worker-1"
leasettl = "30s"
allowlegacyunidentifiedtask = false
resultspooldir = %q

[client.db]
drivename = "mysql"
dsn = "root:crocodile@tcp(127.0.0.1:3306)/crocodile?parseTime=true"
maxidle = 2
maxconn = 5
maxquerytime = "5s"
`, spoolDir)
}

func TestP7ServerStartupValidation(t *testing.T) {
	etcdValid := strings.Replace(
		strings.Replace(p7ValidServerTOML, "nodes = [\"master-1\"]", "nodes = []", 1),
		"enable = false", "enable = true", 1)
	etcdNoEndpoints := strings.Replace(etcdValid, "endpoints = [\"127.0.0.1:2379\"]", "endpoints = []", 1)
	etcdBadPrefix := strings.Replace(etcdValid, `keyprefix = "/crocodile"`, `keyprefix = "crocodile"`, 1)
	etcdWithNodes := strings.Replace(p7ValidServerTOML, "enable = false", "enable = true", 1)
	cases := []struct {
		name    string
		content string
		wantErr bool
	}{
		{name: "valid_static", content: p7ValidServerTOML},
		{name: "valid_etcd", content: etcdValid},
		{name: "missing_secret", content: strings.Replace(p7ValidServerTOML, `secrettoken = "p7-production-secret"`, `secrettoken = ""`, 1), wantErr: true},
		{name: "missing_db_dsn", content: strings.Replace(p7ValidServerTOML, "dsn = \"root:crocodile@tcp(127.0.0.1:3306)/crocodile?parseTime=true\"", "dsn = \"\"", 1), wantErr: true},
		{name: "sqlite_not_allowed", content: strings.Replace(p7ValidServerTOML, "drivename = \"mysql\"", "drivename = \"sqlite3\"", 1), wantErr: true},
		{name: "maxconn_zero", content: strings.Replace(p7ValidServerTOML, "maxconn = 5", "maxconn = 0", 1), wantErr: true},
		{name: "maxidle_above_maxconn", content: strings.Replace(p7ValidServerTOML, "maxidle = 2", "maxidle = 9", 1), wantErr: true},
		{name: "maxquerytime_zero", content: strings.Replace(p7ValidServerTOML, "maxquerytime = \"5s\"", "maxquerytime = \"0s\"", 1), wantErr: true},
		{name: "missing_redis", content: strings.Replace(p7ValidServerTOML, "addr = \"127.0.0.1:6379\"", "addr = \"\"", 1), wantErr: true},
		{name: "missing_nodeid", content: strings.Replace(p7ValidServerTOML, "nodeid = \"master-1\"", "nodeid = \"\"", 1), wantErr: true},
		{name: "nodeid_not_in_nodes", content: strings.Replace(p7ValidServerTOML, "nodes = [\"master-1\"]", "nodes = [\"master-2\"]", 1), wantErr: true},
		{name: "duplicate_nodes", content: strings.Replace(p7ValidServerTOML, "nodes = [\"master-1\"]", "nodes = [\"master-1\", \"master-1\"]", 1), wantErr: true},
		{name: "etcd_with_nodes", content: etcdWithNodes, wantErr: true},
		{name: "etcd_without_endpoints", content: etcdNoEndpoints, wantErr: true},
		{name: "etcd_keyprefix_invalid", content: etcdBadPrefix, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			loadCoreConfForTest(t, tc.content)
			err := config.ValidateServerStartup(config.CoreConf)
			if tc.wantErr && err == nil {
				t.Fatalf("ValidateServerStartup() = nil, want error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("ValidateServerStartup() error = %v", err)
			}
		})
	}
}

func TestP7WorkerStartupValidation(t *testing.T) {
	validSpool := p7DurableSpoolDir(t)
	valid := p7WorkerTOML(validSpool)
	loadCoreConfForTest(t, valid)
	if err := config.ValidateWorkerStartup(config.CoreConf); err != nil {
		t.Fatalf("valid worker config rejected: %v", err)
	}
	if info, err := os.Stat(validSpool); err != nil || !info.IsDir() {
		t.Fatalf("valid spool dir was not prepared: info=%v err=%v", info, err)
	}

	// 文件路径不能作为 ResultSpoolDir。
	wd, _ := os.Getwd()
	filePath := filepath.Join(wd, fmt.Sprintf(".p7-not-a-dir-%d", time.Now().UnixNano()))
	if err := os.WriteFile(filePath, []byte("x"), 0o644); err != nil {
		t.Fatalf("write file error = %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(filePath) })
	// 临时目录下的 spool 必须被生产启动保护拒绝。
	tempSpool := filepath.Join(os.TempDir(), fmt.Sprintf("p7-temp-spool-%d", time.Now().UnixNano()))

	cases := []struct {
		name    string
		content string
		wantErr bool
	}{
		{name: "empty_workerid", content: strings.Replace(valid, `workerid = "worker-1"`, `workerid = ""`, 1), wantErr: true},
		{name: "whitespace_workerid", content: strings.Replace(valid, `workerid = "worker-1"`, `workerid = " worker-1 "`, 1), wantErr: true},
		{name: "lease_too_short", content: strings.Replace(valid, `leasettl = "30s"`, `leasettl = "5s"`, 1), wantErr: true},
		{name: "legacy_flag_forbidden_in_production", content: strings.Replace(valid, "allowlegacyunidentifiedtask = false", "allowlegacyunidentifiedtask = true", 1), wantErr: true},
		{name: "missing_client_dsn", content: strings.Replace(valid, `dsn = "root:crocodile@tcp(127.0.0.1:3306)/crocodile?parseTime=true"`, `dsn = ""`, 1), wantErr: true},
		{name: "sqlite_client_db", content: strings.Replace(valid, `drivename = "mysql"`, `drivename = "sqlite3"`, 1), wantErr: true},
		{name: "empty_spool", content: strings.Replace(valid, fmt.Sprintf("resultspooldir = %q", validSpool), `resultspooldir = ""`, 1), wantErr: true},
		{name: "spool_under_temp", content: p7WorkerTOML(tempSpool), wantErr: true},
		{name: "spool_is_file", content: p7WorkerTOML(filePath), wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			loadCoreConfForTest(t, tc.content)
			err := config.ValidateWorkerStartup(config.CoreConf)
			if tc.wantErr && err == nil {
				t.Fatalf("ValidateWorkerStartup() = nil, want error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("ValidateWorkerStartup() error = %v", err)
			}
		})
	}
	// 被拒绝的临时目录不应被创建。
	if _, err := os.Stat(tempSpool); !os.IsNotExist(err) {
		t.Fatalf("temporary spool dir %s should not be created, stat err=%v", tempSpool, err)
	}
}
