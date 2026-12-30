package execution

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
)

// setupP7IsolatedDatabase 为 P7 迁移测试创建独立临时数据库，避免污染共享测试库中
// 原有迁移测试依赖的 historical id 假设。
func setupP7IsolatedDatabase(t *testing.T) {
	t.Helper()
	baseDSN := os.Getenv(testMySQLDSNEnv)
	if baseDSN == "" {
		t.Skipf("%s is not set; skipping real MySQL migration test", testMySQLDSNEnv)
	}
	baseCfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("mysql.ParseDSN() error = %v", err)
	}
	adminCfg := *baseCfg
	adminCfg.DBName = ""
	admin, err := sql.Open("mysql", adminCfg.FormatDSN())
	if err != nil {
		t.Fatalf("sql.Open(admin) error = %v", err)
	}
	if err := admin.Ping(); err != nil {
		_ = admin.Close()
		t.Fatalf("admin Ping() error = %v", err)
	}
	dbName := fmt.Sprintf("crocodile_p7_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE DATABASE `" + dbName + "` CHARACTER SET utf8mb4"); err != nil {
		_ = admin.Close()
		t.Fatalf("CREATE DATABASE error = %v", err)
	}
	t.Cleanup(func() {
		db.CloseDb()
		_, _ = admin.Exec("DROP DATABASE IF EXISTS `" + dbName + "`")
		_ = admin.Close()
	})
	freshCfg := *baseCfg
	freshCfg.DBName = dbName
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(freshCfg.FormatDSN()),
		db.MaxIdleConnection(2),
		db.MaxOpenConnection(5),
		db.MaxQueryTime(10*time.Second),
	); err != nil {
		t.Fatalf("db.NewDb(fresh) error = %v", err)
	}
}

func TestP7MigrationFreshDatabaseAndIdempotent(t *testing.T) {
	setupP7IsolatedDatabase(t)
	ctx := context.Background()
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("fresh ApplyPhase5Migration() error = %v", err)
	}
	// 重复执行迁移必须幂等，不报错且不破坏已初始化 schema/序列。
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("repeat ApplyPhase5Migration() error = %v", err)
	}
	if err := VerifyPhase5Schema(ctx); err != nil {
		t.Fatalf("VerifyPhase5Schema() error = %v", err)
	}
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query id sequence error = %v", err)
	}
	if nextID < 1 {
		t.Fatalf("fresh id sequence next_id = %d, want >= 1", nextID)
	}
}

func TestP7MigrationMultiInstanceConcurrentAndPreservesLegacyData(t *testing.T) {
	setupP7IsolatedDatabase(t)
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	for _, stmt := range []string{
		`CREATE TABLE crocodile_log (
			id INT AUTO_INCREMENT,
			name VARCHAR(30) NOT NULL DEFAULT '',
			taskid CHAR(20) NOT NULL DEFAULT '',
			starttime BIGINT NOT NULL DEFAULT 0,
			endtime BIGINT NOT NULL DEFAULT 0,
			totalruntime INT NOT NULL DEFAULT 0,
			status INT NOT NULL DEFAULT 0,
			taskresps MEDIUMTEXT,
			triggertype INT NOT NULL DEFAULT 0,
			errcode INT NOT NULL DEFAULT 0,
			errmsg TEXT,
			errtasktype INT NOT NULL DEFAULT 0,
			errtaskid CHAR(20) NOT NULL DEFAULT '',
			errtask CHAR(30) NOT NULL DEFAULT '',
			PRIMARY KEY (id),
			KEY idx_name (name),
			KEY idx_s_t (starttime, taskid)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE crocodile_task (
			id CHAR(20) NOT NULL,
			PRIMARY KEY (id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			_ = conn.Close()
			t.Fatalf("setup isolated legacy table error = %v\n%s", err, stmt)
		}
	}
	if _, err := conn.ExecContext(ctx,
		`INSERT INTO crocodile_log (name, taskid, starttime, endtime, status, taskresps, triggertype)
		 VALUES ('p7-legacy', '310', 1, 2, 1, 'legacy-result-payload', 0)`); err != nil {
		_ = conn.Close()
		t.Fatalf("insert legacy log row error = %v", err)
	}
	const legacyTaskID = "9223372036854774000"
	if _, err := conn.ExecContext(ctx,
		`INSERT INTO crocodile_task (id) VALUES (?)`, legacyTaskID); err != nil {
		_ = conn.Close()
		t.Fatalf("insert legacy task error = %v", err)
	}
	_ = conn.Close()

	// 模拟 4 个 Master/Worker 实例同时启动执行迁移；MySQL GET_LOCK 必须串行化，
	// 全部成功且返回后 schema 完整。
	const instances = 4
	start := make(chan struct{})
	errCh := make(chan error, instances)
	var wg sync.WaitGroup
	for i := 0; i < instances; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			c, err := db.GetConn(ctx)
			if err != nil {
				errCh <- fmt.Errorf("instance %d get conn: %w", idx, err)
				return
			}
			defer c.Close()
			if err := ApplyPhase5MigrationOnConn(ctx, c); err != nil {
				errCh <- fmt.Errorf("instance %d migration: %w", idx, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent migration failed: %v", err)
	}
	if t.Failed() {
		return
	}
	if err := VerifyPhase5Schema(ctx); err != nil {
		t.Fatalf("VerifyPhase5Schema() error = %v", err)
	}
	// 重复执行仍安全。
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("post-concurrent repeat migration error = %v", err)
	}
	checkConn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn(check) error = %v", err)
	}
	defer checkConn.Close()
	var payload string
	if err := checkConn.QueryRowContext(ctx,
		"SELECT taskresps FROM crocodile_log WHERE name = 'p7-legacy' LIMIT 1").Scan(&payload); err != nil {
		t.Fatalf("query preserved legacy log error = %v", err)
	}
	if payload != "legacy-result-payload" {
		t.Fatalf("legacy log payload = %q, want preserved", payload)
	}
	var legacyTaskCount int
	if err := checkConn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM crocodile_task WHERE id = ?", legacyTaskID).Scan(&legacyTaskCount); err != nil {
		t.Fatalf("query preserved legacy task error = %v", err)
	}
	if legacyTaskCount != 1 {
		t.Fatalf("legacy task count = %d, want 1 (must not delete historical data)", legacyTaskCount)
	}
	var nextID uint64
	if err := checkConn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query id sequence error = %v", err)
	}
	if nextID <= 9223372036854774000 {
		t.Fatalf("id sequence next_id = %d, must be above historical max id", nextID)
	}
}
