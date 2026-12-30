package model

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/casbin/casbin/v2"
	cascbinmodel "github.com/casbin/casbin/v2/model"
	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/common/utils"
	"github.com/labulaka521/crocodile/core/config"
	"github.com/labulaka521/crocodile/core/execution"
	pb "github.com/labulaka521/crocodile/core/proto"
	"github.com/labulaka521/crocodile/core/utils/define"
)

var modelTestTaskIDPattern = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)

// setupModelIDTestDatabase creates an isolated database for this test so it can
// use the real model/DB code paths without disturbing other package tests.
func setupModelIDTestDatabase(t *testing.T) string {
	t.Helper()
	baseDSN := os.Getenv("CROCODILE_TEST_MYSQL_DSN")
	if baseDSN == "" {
		t.Skip("CROCODILE_TEST_MYSQL_DSN is not set; skipping real MySQL model integration test")
	}
	baseCfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("mysql.ParseDSN() error = %v", err)
	}
	dbName := fmt.Sprintf("crocodile_model_ut_%d", time.Now().UnixNano())
	adminCfg := *baseCfg
	adminCfg.DBName = ""
	adminDB, err := sql.Open("mysql", adminCfg.FormatDSN())
	if err != nil {
		t.Fatalf("sql.Open(admin) error = %v", err)
	}
	if err := adminDB.Ping(); err != nil {
		_ = adminDB.Close()
		t.Fatalf("admin Ping() error = %v", err)
	}
	if _, err := adminDB.Exec("CREATE DATABASE `" + dbName + "` CHARACTER SET utf8mb4"); err != nil {
		_ = adminDB.Close()
		t.Fatalf("CREATE DATABASE %s error = %v", dbName, err)
	}
	t.Cleanup(func() {
		_, _ = adminDB.Exec("DROP DATABASE IF EXISTS `" + dbName + "`")
		_ = adminDB.Close()
	})

	testCfg := *baseCfg
	testCfg.DBName = dbName
	testDSN := testCfg.FormatDSN()
	confPath := t.TempDir() + "\\core.toml"
	confContent := fmt.Sprintf(`[server.db]
drivename = "mysql"
dsn = %q
maxidle = 4
maxconn = 8
maxquerytime = "10s"
`, testDSN)
	if err := os.WriteFile(confPath, []byte(confContent), 0o600); err != nil {
		t.Fatalf("write temp config error = %v", err)
	}
	if err := log.InitLog(); err != nil {
		t.Fatalf("log.InitLog() error = %v", err)
	}
	config.Init(confPath)
	if err := InitDb(); err != nil {
		t.Fatalf("InitDb() error = %v", err)
	}

	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()
	for _, stmt := range []string{
		`CREATE TABLE crocodile_host (
			id CHAR(20) NOT NULL,
			addr VARCHAR(64) NOT NULL DEFAULT '',
			hostname VARCHAR(64) NOT NULL DEFAULT '',
			runningTasks TEXT,
			weight INT NOT NULL DEFAULT 0,
			stop TINYINT NOT NULL DEFAULT 0,
			version VARCHAR(32) NOT NULL DEFAULT '',
			lastUpdateTimeUnix BIGINT NOT NULL DEFAULT 0,
			remark VARCHAR(255) NOT NULL DEFAULT '',
			PRIMARY KEY (id),
			KEY idx_addr (addr)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE crocodile_hostgroup (
			id CHAR(20) NOT NULL,
			name VARCHAR(64) NOT NULL DEFAULT '',
			remark VARCHAR(255) NOT NULL DEFAULT '',
			createByID CHAR(20) NOT NULL DEFAULT '',
			hostIDs TEXT,
			createTime BIGINT NOT NULL DEFAULT 0,
			updateTime BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY (id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE crocodile_user (
			id CHAR(20) NOT NULL,
			name VARCHAR(30) NOT NULL DEFAULT '',
			hashpassword VARCHAR(100) NOT NULL DEFAULT '',
			role INT NOT NULL DEFAULT 0,
			forbid TINYINT NOT NULL DEFAULT 0,
			createTime BIGINT NOT NULL DEFAULT 0,
			updateTime BIGINT NOT NULL DEFAULT 0,
			PRIMARY KEY (id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("create model test table error = %v\n%s", err, stmt)
		}
	}
	if err := execution.ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("execution.ApplyPhase5Migration() error = %v", err)
	}
	// In-memory casbin enforcer avoids needing casbin_rule/adapter for AddUser.
	modeltext := `
[request_definition]
r = sub, obj, act

[policy_definition]
p = sub, obj, act

[role_definition]
g = _, _

[policy_effect]
e = some(where (p.eft == allow))

[matchers]
m = g(r.sub, p.sub) && keyMatch(r.obj, p.obj) && regexMatch(r.act, p.act)
`
	m, err := cascbinmodel.NewModelFromString(modeltext)
	if err != nil {
		t.Fatalf("casbin model error = %v", err)
	}
	enforcer, err = casbin.NewEnforcer(m)
	if err != nil {
		t.Fatalf("casbin.NewEnforcer() error = %v", err)
	}
	return dbName
}

func TestPhase5GlobalIDSharedAcrossModelEntities(t *testing.T) {
	setupModelIDTestDatabase(t)
	ctx := context.Background()

	// Task ID is allocated by the router via the same utils.GetID call used by
	// CreateTask/CloneTask; exercise the exact shared allocator.
	taskID, err := utils.GetID(ctx)
	if err != nil {
		t.Fatalf("task utils.GetID() error = %v", err)
	}
	hostID, err := RegistryNewHost(ctx, &pb.RegistryReq{
		Ip: "10.0.0.1", Port: 18001, Hostname: "host-1", Weight: 1, Version: "1.0",
	})
	if err != nil || hostID == "" {
		t.Fatalf("RegistryNewHost() = %q, %v; want non-empty id", hostID, err)
	}
	if err := CreateHostgroup(ctx, "hg-1", "remark", taskID, []string{hostID}); err != nil {
		t.Fatalf("CreateHostgroup() error = %v", err)
	}
	if err := AddUser(ctx, "user-1", "hash", define.AdminUser); err != nil {
		t.Fatalf("AddUser() error = %v", err)
	}

	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()
	var hostgroupID, userID string
	if err := conn.QueryRowContext(ctx,
		"SELECT id FROM crocodile_hostgroup WHERE name = 'hg-1'").Scan(&hostgroupID); err != nil {
		t.Fatalf("query hostgroup id: %v", err)
	}
	if err := conn.QueryRowContext(ctx,
		"SELECT id FROM crocodile_user WHERE name = 'user-1'").Scan(&userID); err != nil {
		t.Fatalf("query user id: %v", err)
	}
	ids := map[string]string{
		"task": taskID, "host": hostID, "hostgroup": hostgroupID, "user": userID,
	}
	seen := map[string]string{}
	for entity, id := range ids {
		if !modelTestTaskIDPattern.MatchString(id) {
			t.Fatalf("%s id %q does not match frozen TaskID format", entity, id)
		}
		if other, dup := seen[id]; dup {
			t.Fatalf("%s and %s received duplicate id %q", entity, other, id)
		}
		seen[id] = entity
	}
	// Contract: task/host/hostgroup/user all take from the single global row.
	if taskID != "1" || hostID != "2" || hostgroupID != "3" || userID != "4" {
		t.Fatalf("allocated ids task=%s host=%s hostgroup=%s user=%s; want 1/2/3/4",
			taskID, hostID, hostgroupID, userID)
	}
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query sequence next_id: %v", err)
	}
	if nextID != 5 {
		t.Fatalf("next_id after four entity inserts = %d, want 5", nextID)
	}
}

func TestPhase5GlobalIDConcurrentMultiEntityCreation(t *testing.T) {
	setupModelIDTestDatabase(t)
	ctx := context.Background()

	const perEntity = 5
	var wg sync.WaitGroup
	hostCh := make(chan string, perEntity)
	taskCh := make(chan string, perEntity)
	errCh := make(chan error, perEntity*3)

	for i := 0; i < perEntity; i++ {
		i := i
		wg.Add(3)
		go func() {
			defer wg.Done()
			id, err := utils.GetID(ctx)
			if err != nil {
				errCh <- err
				return
			}
			taskCh <- id
		}()
		go func() {
			defer wg.Done()
			id, err := RegistryNewHost(ctx, &pb.RegistryReq{
				Ip: fmt.Sprintf("10.0.1.%d", i+1), Port: int32(18100 + i),
				Hostname: fmt.Sprintf("concurrent-host-%d", i), Weight: 1, Version: "1.0",
			})
			if err != nil || id == "" {
				errCh <- fmt.Errorf("RegistryNewHost(%d) = %q, %v", i, id, err)
				return
			}
			hostCh <- id
		}()
		go func() {
			defer wg.Done()
			if err := CreateHostgroup(ctx, fmt.Sprintf("concurrent-hg-%d", i), "", "admin", nil); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(hostCh)
	close(taskCh)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent entity creation error = %v", err)
	}

	seen := map[string]bool{}
	total := 0
	for id := range taskCh {
		total++
		if !modelTestTaskIDPattern.MatchString(id) || seen[id] {
			t.Fatalf("invalid or duplicate task-like id %q", id)
		}
		seen[id] = true
	}
	for id := range hostCh {
		total++
		if !modelTestTaskIDPattern.MatchString(id) || seen[id] {
			t.Fatalf("invalid or duplicate host id %q", id)
		}
		seen[id] = true
	}
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, "SELECT id FROM crocodile_hostgroup")
	if err != nil {
		t.Fatalf("query concurrent hostgroup ids: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan hostgroup id: %v", err)
		}
		total++
		if !modelTestTaskIDPattern.MatchString(id) || seen[id] {
			t.Fatalf("invalid or duplicate hostgroup id %q", id)
		}
		seen[id] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate hostgroup ids: %v", err)
	}
	if total != perEntity*3 {
		t.Fatalf("collected %d entity ids, want %d", total, perEntity*3)
	}
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query sequence next_id: %v", err)
	}
	if nextID != uint64(total+1) {
		t.Fatalf("next_id after %d concurrent entity inserts = %d, want %d", total, nextID, total+1)
	}
}
