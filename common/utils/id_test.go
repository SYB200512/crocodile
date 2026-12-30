package utils

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/common/db"
)

const testMySQLDSNEnv = "CROCODILE_TEST_MYSQL_DSN"

var testTaskIDPattern = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)

func openTestMySQL(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	raw, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open() error = %v", err)
	}
	raw.SetMaxOpenConns(16)
	raw.SetMaxIdleConns(16)
	if err := raw.Ping(); err != nil {
		_ = raw.Close()
		t.Fatalf("Ping() error = %v", err)
	}
	return raw
}

func createTestSequenceTable(t *testing.T, raw *sql.DB, table string, start uint64) {
	t.Helper()
	ctx := context.Background()
	if _, err := raw.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (
		name VARCHAR(64) NOT NULL,
		next_id BIGINT UNSIGNED NOT NULL,
		updated_at BIGINT NOT NULL DEFAULT 0,
		PRIMARY KEY (name)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, "`"+table+"`")); err != nil {
		t.Fatalf("create test sequence table %s: %v", table, err)
	}
	if _, err := raw.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO `%s` (name, next_id, updated_at) VALUES (?, ?, ?)", table),
		idSequenceName, start, time.Now().Unix()); err != nil {
		t.Fatalf("seed test sequence table %s: %v", table, err)
	}
	t.Cleanup(func() {
		_, _ = raw.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE IF EXISTS `%s`", table))
	})
}

func testSequenceTableName() string {
	return fmt.Sprintf("crocodile_id_sequence_ut_%d", time.Now().UnixNano())
}

func requireTestDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv(testMySQLDSNEnv)
	if dsn == "" {
		t.Skipf("%s is not set; skipping real MySQL integration test", testMySQLDSNEnv)
	}
	return dsn
}

func TestGetIDFailsClosedWithoutDatabase(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	id, err := GetID(ctx)
	if !errors.Is(err, ErrIDSequenceUnavailable) {
		t.Fatalf("GetID() = %q, %v; want ErrIDSequenceUnavailable", id, err)
	}
	if id != "" {
		t.Fatalf("GetID() returned id %q on error", id)
	}
}

func TestIDSequenceConcurrentAcrossConnections(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, 1)

	poolA := openTestMySQL(t, dsn)
	defer poolA.Close()
	poolB := openTestMySQL(t, dsn)
	defer poolB.Close()

	const connectionsPerPool = 4
	const idsPerConnection = 50
	const total = connectionsPerPool * idsPerConnection * 2

	var wg sync.WaitGroup
	ids := make(chan string, total)
	for _, pool := range []*sql.DB{poolA, poolB} {
		for i := 0; i < connectionsPerPool; i++ {
			wg.Add(1)
			go func(pool *sql.DB) {
				defer wg.Done()
				conn, err := pool.Conn(context.Background())
				if err != nil {
					t.Errorf("pool.Conn() error = %v", err)
					return
				}
				defer conn.Close()
				for j := 0; j < idsPerConnection; j++ {
					id, err := nextIDOnConnTable(context.Background(), conn, table, idSequenceName)
					if err != nil {
						t.Errorf("nextIDOnConnTable() error = %v", err)
						return
					}
					ids <- id
				}
			}(pool)
		}
	}
	wg.Wait()
	close(ids)

	seen := make(map[string]bool, total)
	count := 0
	for id := range ids {
		count++
		if !testTaskIDPattern.MatchString(id) {
			t.Fatalf("generated id %q does not match frozen TaskID format", id)
		}
		if _, err := strconv.ParseInt(id, 10, 64); err != nil {
			t.Fatalf("generated id %q is not a positive int64: %v", id, err)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q allocated across concurrent connections/process pools", id)
		}
		seen[id] = true
	}
	if count != total {
		t.Fatalf("allocated %d ids, want %d", count, total)
	}
	for n := 1; n <= total; n++ {
		if !seen[strconv.Itoa(n)] {
			t.Fatalf("allocated ids are not contiguous: missing %d", n)
		}
	}
}

func TestIDSequenceRestartAndCrashDoNotReuse(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, 1)

	// First process allocates 1 then exits.
	pool1 := openTestMySQL(t, dsn)
	conn1, err := pool1.Conn(context.Background())
	if err != nil {
		t.Fatalf("pool1.Conn() error = %v", err)
	}
	first, err := nextIDOnConnTable(context.Background(), conn1, table, idSequenceName)
	_ = conn1.Close()
	_ = pool1.Close()
	if err != nil || first != "1" {
		t.Fatalf("first allocation = %q, %v; want \"1\", nil", first, err)
	}

	// A restarted process opens a brand new pool and must continue at 2.
	pool2 := openTestMySQL(t, dsn)
	defer pool2.Close()
	conn2, err := pool2.Conn(context.Background())
	if err != nil {
		t.Fatalf("pool2.Conn() error = %v", err)
	}
	second, err := nextIDOnConnTable(context.Background(), conn2, table, idSequenceName)
	if err != nil || second != "2" {
		t.Fatalf("second allocation after restart = %q, %v; want \"2\", nil", second, err)
	}

	// Simulate a crash after the sequence UPDATE committed but before the
	// caller could read/return the allocated ID: the consumed ID must be
	// skipped, never reissued.
	res, err := conn2.ExecContext(context.Background(),
		fmt.Sprintf("UPDATE `%s` SET next_id = LAST_INSERT_ID(next_id) + 1 WHERE name = ? AND next_id <= ?", table),
		idSequenceName, idSequenceMaxID)
	if err != nil {
		t.Fatalf("simulate consumed id update error = %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("simulate consumed id rows affected = %d, want 1", n)
	}
	_ = conn2.Close()

	conn3, err := pool2.Conn(context.Background())
	if err != nil {
		t.Fatalf("pool2.Conn() second error = %v", err)
	}
	defer conn3.Close()
	third, err := nextIDOnConnTable(context.Background(), conn3, table, idSequenceName)
	if err != nil || third != "4" {
		t.Fatalf("allocation after crashed allocation = %q, %v; want \"4\", nil", third, err)
	}
}

func TestIDSequenceExhaustionFailsClosed(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, idSequenceMaxID)

	conn, err := raw.Conn(context.Background())
	if err != nil {
		t.Fatalf("raw.Conn() error = %v", err)
	}
	defer conn.Close()

	last, err := nextIDOnConnTable(context.Background(), conn, table, idSequenceName)
	if err != nil || last != "9223372036854775807" {
		t.Fatalf("last valid allocation = %q, %v; want 9223372036854775807, nil", last, err)
	}
	if _, err := nextIDOnConnTable(context.Background(), conn, table, idSequenceName); !errors.Is(err, ErrIDSequenceExhausted) {
		t.Fatalf("allocation after exhaustion error = %v, want ErrIDSequenceExhausted", err)
	}
	if _, err := nextIDOnConnTable(context.Background(), conn, table, idSequenceName); !errors.Is(err, ErrIDSequenceExhausted) {
		t.Fatalf("second allocation after exhaustion error = %v, want ErrIDSequenceExhausted", err)
	}
}

func TestIDSequenceMissingRowOrTableFailsClosed(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, 1)

	conn, err := raw.Conn(context.Background())
	if err != nil {
		t.Fatalf("raw.Conn() error = %v", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(context.Background(),
		fmt.Sprintf("DELETE FROM `%s` WHERE name = ?", table), idSequenceName); err != nil {
		t.Fatalf("delete sequence row: %v", err)
	}
	if _, err := nextIDOnConnTable(context.Background(), conn, table, idSequenceName); !errors.Is(err, ErrIDSequenceUnavailable) {
		t.Fatalf("missing sequence row error = %v, want ErrIDSequenceUnavailable", err)
	}
	if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE `%s`", table)); err != nil {
		t.Fatalf("drop sequence table: %v", err)
	}
	if _, err := nextIDOnConnTable(context.Background(), conn, table, idSequenceName); !errors.Is(err, ErrIDSequenceUnavailable) {
		t.Fatalf("missing sequence table error = %v, want ErrIDSequenceUnavailable", err)
	}
}

func TestIDSequenceLastInsertIDSemanticsAndSameConnection(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	ctx := context.Background()

	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, 1001)
	conn, err := raw.Conn(ctx)
	if err != nil {
		t.Fatalf("raw.Conn() error = %v", err)
	}
	defer conn.Close()

	var connIDBefore uint64
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connIDBefore); err != nil {
		t.Fatalf("SELECT CONNECTION_ID() error = %v", err)
	}
	first, err := nextIDOnConnTable(ctx, conn, table, idSequenceName)
	if err != nil || first != "1001" {
		t.Fatalf("first allocation = %q, %v; want \"1001\", nil", first, err)
	}
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		fmt.Sprintf("SELECT next_id FROM `%s` WHERE name = ?", table), idSequenceName).Scan(&nextID); err != nil {
		t.Fatalf("select next_id error = %v", err)
	}
	if nextID != 1002 {
		t.Fatalf("next_id after allocation = %d, want 1002 (next unallocated ID)", nextID)
	}
	var sessionLast uint64
	if err := conn.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&sessionLast); err != nil {
		t.Fatalf("SELECT LAST_INSERT_ID() error = %v", err)
	}
	if sessionLast != 1001 {
		t.Fatalf("LAST_INSERT_ID() after allocation = %d, want 1001", sessionLast)
	}
	var connIDAfter uint64
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connIDAfter); err != nil {
		t.Fatalf("second SELECT CONNECTION_ID() error = %v", err)
	}
	if connIDBefore != connIDAfter {
		t.Fatalf("allocation changed physical connection: %d -> %d", connIDBefore, connIDAfter)
	}
	second, err := nextIDOnConnTable(ctx, conn, table, idSequenceName)
	if err != nil || second != "1002" {
		t.Fatalf("second allocation = %q, %v; want \"1002\", nil", second, err)
	}

	// Document the rejected alternative on real MySQL: with next_id as the
	// next unallocated value, LAST_INSERT_ID(next_id + 1) stores 1002 and
	// returns 1002, skipping 1001.
	altTable := testSequenceTableName()
	createTestSequenceTable(t, raw, altTable, 1001)
	altConn, err := raw.Conn(ctx)
	if err != nil {
		t.Fatalf("raw.Conn() alt error = %v", err)
	}
	defer altConn.Close()
	if _, err := altConn.ExecContext(ctx,
		fmt.Sprintf("UPDATE `%s` SET next_id = LAST_INSERT_ID(next_id + 1) WHERE name = ?", altTable),
		idSequenceName); err != nil {
		t.Fatalf("alternative update error = %v", err)
	}
	if err := altConn.QueryRowContext(ctx,
		fmt.Sprintf("SELECT next_id FROM `%s` WHERE name = ?", altTable), idSequenceName).Scan(&nextID); err != nil {
		t.Fatalf("alternative select next_id error = %v", err)
	}
	if err := altConn.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&sessionLast); err != nil {
		t.Fatalf("alternative select last insert id error = %v", err)
	}
	if nextID != 1002 || sessionLast != 1002 {
		t.Fatalf("alternative semantics next_id=%d LAST_INSERT_ID()=%d, want 1002/1002", nextID, sessionLast)
	}
}

func TestIDSequenceBusinessWriteFailureDoesNotReuseID(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	ctx := context.Background()
	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, 1)

	entityTable := testSequenceTableName() + "_entity"
	if _, err := raw.ExecContext(ctx, fmt.Sprintf("CREATE TABLE `%s` (\n"+
		"id VARCHAR(64) NOT NULL,\n"+
		"name VARCHAR(64) NOT NULL,\n"+
		"PRIMARY KEY (id)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4", entityTable)); err != nil {
		t.Fatalf("create entity table: %v", err)
	}
	t.Cleanup(func() {
		_, _ = raw.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE IF EXISTS `%s`", entityTable))
	})

	seqConn, err := raw.Conn(ctx)
	if err != nil {
		t.Fatalf("seq conn error = %v", err)
	}
	defer seqConn.Close()
	writeConn, err := raw.Conn(ctx)
	if err != nil {
		t.Fatalf("write conn error = %v", err)
	}
	defer writeConn.Close()

	firstID, err := nextIDOnConnTable(ctx, seqConn, table, idSequenceName)
	if err != nil || firstID != "1" {
		t.Fatalf("first allocation = %q, %v; want \"1\", nil", firstID, err)
	}
	// Business transaction fails/rolls back after ID 1 was already allocated.
	tx, err := writeConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx() error = %v", err)
	}
	if _, err := tx.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO `%s` (id, name) VALUES (?, ?)", entityTable), firstID, "rolled-back"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("insert in tx error = %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback() error = %v", err)
	}

	secondID, err := nextIDOnConnTable(ctx, seqConn, table, idSequenceName)
	if err != nil || secondID != "2" {
		t.Fatalf("second allocation after business rollback = %q, %v; want \"2\", nil", secondID, err)
	}
	if _, err := writeConn.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO `%s` (id, name) VALUES (?, ?)", entityTable), secondID, "ok"); err != nil {
		t.Fatalf("insert second entity: %v", err)
	}
	// Business insert failure (duplicate key) must not recycle the ID either.
	thirdID, err := nextIDOnConnTable(ctx, seqConn, table, idSequenceName)
	if err != nil || thirdID != "3" {
		t.Fatalf("third allocation = %q, %v; want \"3\", nil", thirdID, err)
	}
	if _, err := writeConn.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO `%s` (id, name) VALUES (?, ?)", entityTable), thirdID, "ok"); err != nil {
		t.Fatalf("insert third entity: %v", err)
	}
	if _, err := writeConn.ExecContext(ctx,
		fmt.Sprintf("INSERT INTO `%s` (id, name) VALUES (?, ?)", entityTable), thirdID, "dup"); err == nil {
		t.Fatal("duplicate entity insert unexpectedly succeeded")
	}
	fourthID, err := nextIDOnConnTable(ctx, seqConn, table, idSequenceName)
	if err != nil || fourthID != "4" {
		t.Fatalf("fourth allocation = %q, %v; want \"4\", nil", fourthID, err)
	}
	var rolledBackCount int
	if err := writeConn.QueryRowContext(ctx,
		fmt.Sprintf("SELECT COUNT(*) FROM `%s` WHERE id = ?", entityTable), firstID).Scan(&rolledBackCount); err != nil {
		t.Fatalf("count rolled back id: %v", err)
	}
	if rolledBackCount != 0 {
		t.Fatalf("rolled back id %q unexpectedly exists in entity table", firstID)
	}
}

func TestIDSequenceSharedAcrossEntityTypes(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	ctx := context.Background()
	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, 1)
	conn, err := raw.Conn(ctx)
	if err != nil {
		t.Fatalf("raw.Conn() error = %v", err)
	}
	defer conn.Close()

	entityAllocations := make(map[string]string)
	for _, entity := range []string{"task", "host", "hostgroup", "user"} {
		id, err := nextIDOnConnTable(ctx, conn, table, idSequenceName)
		if err != nil {
			t.Fatalf("allocate for entity %s error = %v", entity, err)
		}
		entityAllocations[entity] = id
	}
	want := map[string]string{"task": "1", "host": "2", "hostgroup": "3", "user": "4"}
	for entity, wantID := range want {
		if got := entityAllocations[entity]; got != wantID {
			t.Fatalf("entity %s allocated %q, want %q", entity, got, wantID)
		}
	}
	var rowCount int
	if err := conn.QueryRowContext(ctx,
		fmt.Sprintf("SELECT COUNT(*) FROM `%s`", table)).Scan(&rowCount); err != nil {
		t.Fatalf("count sequence rows: %v", err)
	}
	if rowCount != 1 {
		t.Fatalf("sequence table row count = %d, want single global row", rowCount)
	}
}

func TestIDSequenceReadOnlySessionFailsClosed(t *testing.T) {
	dsn := requireTestDSN(t)
	raw := openTestMySQL(t, dsn)
	defer raw.Close()
	ctx := context.Background()
	table := testSequenceTableName()
	createTestSequenceTable(t, raw, table, 1001)
	conn, err := raw.Conn(ctx)
	if err != nil {
		t.Fatalf("raw.Conn() error = %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "SET SESSION transaction_read_only = ON"); err != nil {
		t.Fatalf("SET SESSION transaction_read_only failed: %v", err)
	}
	if id, err := nextIDOnConnTable(ctx, conn, table, idSequenceName); !errors.Is(err, ErrIDSequenceUnavailable) {
		t.Fatalf("read-only allocation = %q, %v; want ErrIDSequenceUnavailable", id, err)
	}
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		fmt.Sprintf("SELECT next_id FROM `%s` WHERE name = ?", table), idSequenceName).Scan(&nextID); err != nil {
		t.Fatalf("select next_id after read-only failure: %v", err)
	}
	if nextID != 1001 {
		t.Fatalf("next_id after read-only failure = %d, want unchanged 1001", nextID)
	}
}

func TestGetIDUnavailableMySQLFailsClosed(t *testing.T) {
	// Keep this test last: db.NewDb sets the package-global pool.
	err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn("root:bad@tcp(127.0.0.1:1)/crocodile?timeout=200ms"),
		db.MaxIdleConnection(1),
		db.MaxOpenConnection(1),
	)
	if err == nil {
		t.Fatal("db.NewDb() with unreachable MySQL unexpectedly succeeded")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	id, err := GetID(ctx)
	if !errors.Is(err, ErrIDSequenceUnavailable) {
		t.Fatalf("GetID() with unavailable MySQL = %q, %v; want ErrIDSequenceUnavailable", id, err)
	}
	if id != "" {
		t.Fatalf("GetID() returned id %q on unavailable MySQL", id)
	}
}
