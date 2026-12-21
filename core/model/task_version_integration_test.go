package model

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/core/utils/define"
)

const modelTaskTableDDL = `CREATE TABLE crocodile_task (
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

func setupModelTaskVersionTest(t *testing.T) *sql.Conn {
	t.Helper()
	setupModelIDTestDatabase(t)
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(ctx, modelTaskTableDDL); err != nil {
		_ = conn.Close()
		t.Fatalf("create crocodile_task error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func createModelTask(t *testing.T, id, name, taskData string) error {
	t.Helper()
	return CreateTask(context.Background(), id, name, define.TaskType(1), taskData, true,
		nil, false, nil, false, "", 30, nil, define.RoutePolicy(1), 0, "", define.AlarmStatus(0), "u1", "hg1", "")
}

func changeModelTask(t *testing.T, id, hostGroupID, remark string) error {
	t.Helper()
	return ChangeTask(context.Background(), id, true, define.TaskType(1), map[string]interface{}{"command": remark},
		nil, false, nil, false, "", 30, nil, define.RoutePolicy(1), 0, "", define.AlarmStatus(0), hostGroupID, remark)
}

func changeModelTaskExpected(t *testing.T, id string, expectedVersion int64, remark string) (int64, error) {
	t.Helper()
	return ChangeTaskWithVersion(context.Background(), id, expectedVersion, true, define.TaskType(1),
		map[string]interface{}{"command": remark},
		nil, false, nil, false, "", 30, nil, define.RoutePolicy(1), 0, "", define.AlarmStatus(0), "hg1", remark)
}

func taskVersionOf(t *testing.T, conn *sql.Conn, id string) int64 {
	t.Helper()
	var v int64
	if err := conn.QueryRowContext(context.Background(), "SELECT version FROM crocodile_task WHERE id = ?", id).Scan(&v); err != nil {
		t.Fatalf("query version error = %v", err)
	}
	return v
}

func taskRemarkOf(t *testing.T, conn *sql.Conn, id string) string {
	t.Helper()
	var remark string
	if err := conn.QueryRowContext(context.Background(), "SELECT remark FROM crocodile_task WHERE id = ?", id).Scan(&remark); err != nil {
		t.Fatalf("query remark error = %v", err)
	}
	return remark
}

func TestTaskVersionCreateAndChangeIncrement(t *testing.T) {
	conn := setupModelTaskVersionTest(t)
	if err := createModelTask(t, "1001", "task-a", `{"command":"echo 1"}`); err != nil {
		t.Fatalf("CreateTask() error = %v", err)
	}
	if v := taskVersionOf(t, conn, "1001"); v != 1 {
		t.Fatalf("initial version = %d, want 1", v)
	}
	if err := changeModelTask(t, "1001", "hg2", "first"); err != nil {
		t.Fatalf("ChangeTask() error = %v", err)
	}
	if v := taskVersionOf(t, conn, "1001"); v != 2 {
		t.Fatalf("version after first change = %d, want 2", v)
	}
	if r := taskRemarkOf(t, conn, "1001"); r != "first" {
		t.Fatalf("remark = %q, want first", r)
	}
	// Repeating an identical successful update still increments version by 1.
	if err := changeModelTask(t, "1001", "hg2", "first"); err != nil {
		t.Fatalf("repeated ChangeTask() error = %v", err)
	}
	if v := taskVersionOf(t, conn, "1001"); v != 3 {
		t.Fatalf("version after repeated change = %d, want 3", v)
	}
	if err := changeModelTask(t, "missing", "hg1", "x"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing task ChangeTask() err = %v, want ErrTaskNotFound", err)
	}
}

func TestTaskVersionOptimisticUpdate(t *testing.T) {
	conn := setupModelTaskVersionTest(t)
	if err := createModelTask(t, "1002", "task-b", `{"command":"echo 1"}`); err != nil {
		t.Fatalf("CreateTask() error = %v", err)
	}
	newVersion, err := changeModelTaskExpected(t, "1002", 1, "v2")
	if err != nil {
		t.Fatalf("ChangeTaskWithVersion(1) error = %v", err)
	}
	if newVersion != 2 || taskVersionOf(t, conn, "1002") != 2 {
		t.Fatalf("newVersion = %d, db version = %d", newVersion, taskVersionOf(t, conn, "1002"))
	}
	if _, err := changeModelTaskExpected(t, "1002", 1, "stale"); !errors.Is(err, ErrTaskVersionConflict) {
		t.Fatalf("stale expected err = %v, want ErrTaskVersionConflict", err)
	}
	if v := taskVersionOf(t, conn, "1002"); v != 2 {
		t.Fatalf("version after stale = %d, want 2", v)
	}
	if r := taskRemarkOf(t, conn, "1002"); r != "v2" {
		t.Fatalf("remark after stale = %q, want v2", r)
	}
	if _, err := changeModelTaskExpected(t, "missing", 1, "x"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing expected err = %v, want ErrTaskNotFound", err)
	}
	if _, err := changeModelTaskExpected(t, "1002", 0, "x"); !errors.Is(err, ErrTaskVersionConflict) {
		t.Fatalf("invalid expected err = %v, want ErrTaskVersionConflict", err)
	}
}

func TestTaskVersionFailedTransactionRollsBack(t *testing.T) {
	conn := setupModelTaskVersionTest(t)
	ctx := context.Background()
	if err := createModelTask(t, "1003", "task-c", `{"command":"echo 1"}`); err != nil {
		t.Fatalf("CreateTask() error = %v", err)
	}
	if err := changeModelTask(t, "1003", "hg1", "good"); err != nil {
		t.Fatalf("ChangeTask() error = %v", err)
	}
	if v := taskVersionOf(t, conn, "1003"); v != 2 {
		t.Fatalf("version = %d, want 2", v)
	}
	// Force the UPDATE to fail inside the transaction after FOR UPDATE.
	if _, err := conn.ExecContext(ctx,
		"CREATE TRIGGER fail_task_update BEFORE UPDATE ON crocodile_task FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'forced failure'"); err != nil {
		t.Fatalf("create trigger error = %v", err)
	}
	if err := changeModelTask(t, "1003", "hg9", "should-not-commit"); err == nil {
		t.Fatal("ChangeTask() unexpectedly succeeded with failing trigger")
	}
	if v := taskVersionOf(t, conn, "1003"); v != 2 {
		t.Fatalf("version after failed tx = %d, want 2 (rollback)", v)
	}
	if r := taskRemarkOf(t, conn, "1003"); r != "good" {
		t.Fatalf("remark after failed tx = %q, want good (rollback)", r)
	}
	if _, err := conn.ExecContext(ctx, "DROP TRIGGER fail_task_update"); err != nil {
		t.Fatalf("drop trigger error = %v", err)
	}
	// After removing the failure, the same update succeeds and increments.
	if err := changeModelTask(t, "1003", "hg9", "after"); err != nil {
		t.Fatalf("ChangeTask() after trigger drop error = %v", err)
	}
	if v := taskVersionOf(t, conn, "1003"); v != 3 {
		t.Fatalf("version = %d, want 3", v)
	}
	// JSON marshal failure must also leave version untouched.
	if err := ChangeTask(ctx, "1003", true, define.TaskType(1), make(chan int), nil, false, nil, false, "",
		30, nil, define.RoutePolicy(1), 0, "", define.AlarmStatus(0), "hg1", "bad"); err == nil {
		t.Fatal("ChangeTask with unmarshalable taskData unexpectedly succeeded")
	}
	if v := taskVersionOf(t, conn, "1003"); v != 3 {
		t.Fatalf("version after marshal failure = %d, want 3", v)
	}
}

func TestTaskVersionConcurrentChanges(t *testing.T) {
	conn := setupModelTaskVersionTest(t)
	if err := createModelTask(t, "1004", "task-d", `{"command":"echo 1"}`); err != nil {
		t.Fatalf("CreateTask() error = %v", err)
	}
	const workers = 6
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := changeModelTask(t, "1004", "hg1", fmt.Sprintf("conc-%d", i)); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent ChangeTask error = %v", err)
	}
	if v := taskVersionOf(t, conn, "1004"); v != 1+workers {
		t.Fatalf("version after %d concurrent changes = %d, want %d", workers, v, 1+workers)
	}

	// Concurrent optimistic updates with the same expected version: exactly one wins.
	if err := createModelTask(t, "1005", "task-e", `{"command":"echo 1"}`); err != nil {
		t.Fatalf("CreateTask() error = %v", err)
	}
	var success int32
	var mu sync.Mutex
	var conflict int
	errs2 := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := changeModelTaskExpected(t, "1005", 1, fmt.Sprintf("opt-%d", i))
			if err == nil {
				mu.Lock()
				success++
				mu.Unlock()
				return
			}
			if errors.Is(err, ErrTaskVersionConflict) {
				mu.Lock()
				conflict++
				mu.Unlock()
				return
			}
			errs2 <- err
		}(i)
	}
	wg.Wait()
	close(errs2)
	for err := range errs2 {
		t.Fatalf("concurrent optimistic update unexpected error = %v", err)
	}
	if success != 1 || conflict != workers-1 {
		t.Fatalf("success=%d conflict=%d, want 1 and %d", success, conflict, workers-1)
	}
	if v := taskVersionOf(t, conn, "1005"); v != 2 {
		t.Fatalf("version after optimistic race = %d, want 2", v)
	}
}
