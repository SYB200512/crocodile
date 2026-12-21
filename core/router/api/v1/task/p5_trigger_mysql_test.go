package task

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
	commonlog "github.com/labulaka521/crocodile/common/log"
	"github.com/labulaka521/crocodile/core/execution"
	"github.com/labulaka521/crocodile/core/schedule"
	"google.golang.org/grpc"
)

const p5APITaskTableDDL = `CREATE TABLE crocodile_task (
	id CHAR(20) NOT NULL,
	name VARCHAR(30) NOT NULL,
	taskType INT NOT NULL DEFAULT 0,
	taskData MEDIUMTEXT,
	run BOOL NOT NULL DEFAULT true,
	parentTaskIds VARCHAR(380),
	parentRunParallel BOOL NOT NULL DEFAULT false,
	childTaskIds VARCHAR(380),
	childRunParallel BOOL NOT NULL DEFAULT false,
	createByID CHAR(20) NOT NULL DEFAULT '',
	hostGroupID CHAR(20) NOT NULL DEFAULT '',
	cronExpr VARCHAR(1000) NOT NULL DEFAULT '',
	timeout INT NOT NULL DEFAULT -1,
	alarmUserIds VARCHAR(200) NOT NULL DEFAULT '',
	routePolicy INT NOT NULL DEFAULT 0,
	expectCode INT NOT NULL DEFAULT 0,
	expectContent TEXT,
	alarmStatus INT NOT NULL DEFAULT 0,
	remark VARCHAR(100) NOT NULL DEFAULT '',
	version BIGINT NOT NULL DEFAULT 1,
	createTime INT NOT NULL DEFAULT 0,
	updateTime INT NOT NULL DEFAULT 0,
	PRIMARY KEY (id),
	KEY idx_name (name),
	KEY idx_cbi (createByID)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

func decodeJSON(data []byte, v interface{}) error {
	return json.Unmarshal(data, v)
}

func setupP5APIMySQL(t *testing.T) {
	t.Helper()
	baseDSN := os.Getenv("CROCODILE_TEST_MYSQL_DSN")
	if baseDSN == "" {
		t.Skip("CROCODILE_TEST_MYSQL_DSN is not set; skipping real MySQL P5 HTTP API test")
	}
	baseCfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("mysql.ParseDSN() error = %v", err)
	}
	dbName := fmt.Sprintf("crocodile_p5api_%d", time.Now().UnixNano())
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
		t.Fatalf("CREATE DATABASE error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminDB.Exec("DROP DATABASE IF EXISTS `" + dbName + "`")
		_ = adminDB.Close()
	})
	testCfg := *baseCfg
	testCfg.DBName = dbName
	if err := db.NewDb(
		db.Drivename("mysql"), db.Dsn(testCfg.FormatDSN()),
		db.MaxIdleConnection(4), db.MaxOpenConnection(20),
	); err != nil {
		t.Fatalf("db.NewDb() error = %v", err)
	}
	if err := commonlog.InitLog(commonlog.Level("error")); err != nil {
		t.Fatalf("log.InitLog() error = %v", err)
	}
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(ctx, p5APITaskTableDDL); err != nil {
		_ = conn.Close()
		t.Fatalf("create crocodile_task error = %v", err)
	}
	_ = conn.Close()
	if err := execution.ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() after migration error = %v", err)
	}
	defer conn.Close()
	for _, row := range []struct {
		id, name, data, parents, children string
		version                           int64
	}{
		{"90", "parent", `{"command":"echo parent"}`, "", "", 2},
		{"100", "root", `{"command":"echo root"}`, "90", "200", 3},
		{"200", "child", `{"command":"echo child"}`, "", "", 1},
	} {
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO crocodile_task
			 (id,name,taskType,taskData,run,parentTaskIds,parentRunParallel,childTaskIds,childRunParallel,
			  timeout,alarmUserIds,routePolicy,expectCode,expectContent,alarmStatus,createByID,hostGroupID,remark,
			  version,createTime,updateTime)
			 VALUES (?,?,?,?,true,?,false,?,false,30,'',1,0,'',0,'u1','hg1','',?,1,1)`,
			row.id, row.name, 1, row.data, row.parents, row.children, row.version); err != nil {
			t.Fatalf("insert task %s error = %v", row.id, err)
		}
	}
	if ok, err := execution.NewMySQLShardFenceRepo().Activate(ctx, execution.ShardOfTask("100"), 7, "owner-a", "inst-a"); err != nil || !ok {
		t.Fatalf("fence Activate() = (%v, %v)", ok, err)
	}
	oldFactory := newP5MasterExecutor
	newP5MasterExecutor = func() *schedule.MasterExecutor {
		e := schedule.NewMasterExecutor()
		e.RootWaitTimeout = 100 * time.Millisecond
		e.Dial = func(ctx context.Context, nodeTaskID string) (*grpc.ClientConn, error) {
			return nil, errors.New("no worker in HTTP API test")
		}
		return e
	}
	t.Cleanup(func() { newP5MasterExecutor = oldFactory })
}

func TestP5HTTPRealMySQLManualIdempotencyAndRepositoryError(t *testing.T) {
	setupP5APIMySQL(t)
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/api/v1/task/manual", RunManualAPI)
	r.POST("/api/v1/task/retry/root", RunRetryRootAPI)
	r.POST("/api/v1/task/retry/node", RunRetryNodeAPI)
	r.POST("/api/v1/task/compensate", RunCompensateAPI)
	do := func(path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
		return w
	}
	w := do("/api/v1/task/manual", `{"task_id":"100","request_id":"http-real-manual-1"}`)
	if w.Code != http.StatusCreated {
		t.Fatalf("manual real create status = %d body=%s", w.Code, w.Body.String())
	}
	var first rootCreateResponse
	if err := decodeJSON(w.Body.Bytes(), &first); err != nil {
		t.Fatalf("decode first response: %v", err)
	}
	if !first.Created || first.RootExecutionID == "" || first.Status != string(execution.RootPending) {
		t.Fatalf("first response = %+v", first)
	}
	// Repeated same HTTP request returns existing root (200, created=false).
	w = do("/api/v1/task/manual", `{"task_id":"100","request_id":"http-real-manual-1"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("manual real repeat status = %d body=%s", w.Code, w.Body.String())
	}
	var second rootCreateResponse
	_ = decodeJSON(w.Body.Bytes(), &second)
	if second.Created || second.RootExecutionID != first.RootExecutionID {
		t.Fatalf("second response = %+v, first=%+v", second, first)
	}
	// Exactly one persisted Root for this logic request.
	ctx := context.Background()
	conn, _ := db.GetConn(ctx)
	defer conn.Close()
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM crocodile_task_execution WHERE root_execution_id = ?`, first.RootExecutionID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("persisted root count = (%d, %v), want 1", count, err)
	}
	// Real repository target-not-eligible error maps to 400 INVALID_ARGUMENT.
	w = do("/api/v1/task/retry/root", `{"task_id":"100","request_id":"http-real-retry-missing","retry_of_root_execution_id":"R-not-exists"}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("retry missing source status = %d body=%s", w.Code, w.Body.String())
	}
	var e apiErrorResponse
	_ = decodeJSON(w.Body.Bytes(), &e)
	if e.Code != "INVALID_ARGUMENT" || e.RequestID != "http-real-retry-missing" || e.Retryable {
		t.Fatalf("retry missing source body = %+v", e)
	}
	// Compensate missing source maps to 400 as well.
	w = do("/api/v1/task/compensate", `{"task_id":"100","request_id":"http-real-comp-missing","compensate_of_root_execution_id":"R-not-exists","compensate_params":{}}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("compensate missing source status = %d body=%s", w.Code, w.Body.String())
	}
}
