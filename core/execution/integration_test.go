package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/labulaka521/crocodile/common/db"
	"github.com/labulaka521/crocodile/common/utils"
)

const testMySQLDSNEnv = "CROCODILE_TEST_MYSQL_DSN"

var testTaskIDPattern = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)

func setupTestMySQL(t *testing.T) {
	t.Helper()
	dsn := os.Getenv(testMySQLDSNEnv)
	if dsn == "" {
		t.Skipf("%s is not set; skipping real MySQL integration test", testMySQLDSNEnv)
	}
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(dsn),
		db.MaxIdleConnection(2),
		db.MaxOpenConnection(5),
	); err != nil {
		t.Fatalf("db.NewDb() error = %v", err)
	}
	t.Cleanup(db.CloseDb)
	conn, err := db.GetConn(context.Background())
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	ctx := context.Background()
	// Simulate an existing Crocodile database with the legacy log table and no
	// phase 5 execution tables.
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS crocodile_task_execution",
		"DROP TABLE IF EXISTS crocodile_node_execution",
		"DROP TABLE IF EXISTS crocodile_shard_fence",
		"DROP TABLE IF EXISTS crocodile_task_lock",
		"DROP TABLE IF EXISTS crocodile_id_sequence",
		"DROP TABLE IF EXISTS crocodile_execution_snapshot",
		"DROP TABLE IF EXISTS crocodile_internal_probe",
		"DROP TABLE IF EXISTS crocodile_log",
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
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			_ = conn.Close()
			t.Fatalf("setup statement failed: %v\n%s", err, stmt)
		}
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close setup connection: %v", err)
	}
}

func TestPhase5MigrationOnRealMySQLUpgrade(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()

	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
	// Idempotent re-run on an already upgraded database.
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("second ApplyPhase5Migration() error = %v", err)
	}

	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()

	var (
		dataType  string
		maxLength sql.NullInt64
		nullable  string
	)
	if err := conn.QueryRowContext(ctx,
		`SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
		 FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crocodile_task_execution'
		   AND COLUMN_NAME = 'idempotency_key'`).Scan(&dataType, &maxLength, &nullable); err != nil {
		t.Fatalf("query idempotency_key column: %v", err)
	}
	if dataType != "varbinary" || !maxLength.Valid || maxLength.Int64 != 640 || nullable != "NO" {
		t.Fatalf("idempotency_key = %s(%d) nullable=%s, want varbinary(640) NOT NULL",
			dataType, maxLength.Int64, nullable)
	}

	var (
		nonUnique int
		colName   string
		subPart   sql.NullInt64
		seq       int
	)
	if err := conn.QueryRowContext(ctx,
		`SELECT NON_UNIQUE, COLUMN_NAME, SUB_PART, SEQ_IN_INDEX
		 FROM information_schema.STATISTICS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crocodile_task_execution'
		   AND INDEX_NAME = 'uk_root_idempotency'`).Scan(&nonUnique, &colName, &subPart, &seq); err != nil {
		t.Fatalf("query uk_root_idempotency: %v", err)
	}
	if nonUnique != 0 || colName != "idempotency_key" || subPart.Valid || seq != 1 {
		t.Fatalf("uk_root_idempotency = unique:%d col:%s subpart:%v seq:%d, want unique full-column index",
			nonUnique, colName, subPart, seq)
	}

	// Existing crocodile_log must be upgraded without data loss.
	var logCols int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crocodile_log'
		   AND COLUMN_NAME = 'root_execution_id'`).Scan(&logCols); err != nil {
		t.Fatalf("query log column: %v", err)
	}
	if logCols != 1 {
		t.Fatalf("crocodile_log.root_execution_id count = %d, want 1", logCols)
	}
	var logIdx int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.STATISTICS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'crocodile_log'
		   AND INDEX_NAME = 'idx_log_root'`).Scan(&logIdx); err != nil {
		t.Fatalf("query log index: %v", err)
	}
	if logIdx != 1 {
		t.Fatalf("crocodile_log.idx_log_root count = %d, want 1", logIdx)
	}

	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query id sequence row: %v", err)
	}
	if nextID < 1 {
		t.Fatalf("crocodile_id_sequence.next_id = %d, want >= 1", nextID)
	}
}

func TestPhase5MigrationSeedsIDSequenceAboveExistingIDs(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS crocodile_task (
		id CHAR(20) NOT NULL,
		PRIMARY KEY (id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		_ = conn.Close()
		t.Fatalf("ensure legacy crocodile_task: %v", err)
	}
	existingID := "9223372036854775000"
	dirtyID := "T0"
	leadingZeroID := "0001000"
	legacyIDs := []string{existingID, dirtyID, leadingZeroID}
	if _, err := conn.ExecContext(ctx,
		"INSERT IGNORE INTO crocodile_task (id) VALUES (?), (?), (?)",
		existingID, dirtyID, leadingZeroID); err != nil {
		_ = conn.Close()
		t.Fatalf("insert legacy task ids: %v", err)
	}
	_ = conn.Close()
	t.Cleanup(func() {
		c, err := db.GetConn(context.Background())
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = c.ExecContext(context.Background(),
			"DELETE FROM crocodile_task WHERE id IN (?, ?, ?)", legacyIDs[0], legacyIDs[1], legacyIDs[2])
	})

	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() second error = %v", err)
	}
	defer conn.Close()
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query seeded id sequence: %v", err)
	}
	if nextID != 9223372036854775001 {
		t.Fatalf("seeded next_id = %d, want 9223372036854775001 (max legal legacy ID + 1)", nextID)
	}

	// Re-running the migration must never lower an already advanced sequence.
	const advanced = uint64(9223372036854775999)
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_id_sequence SET next_id = ? WHERE name = 'global'", advanced); err != nil {
		t.Fatalf("advance sequence: %v", err)
	}
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("second ApplyPhase5Migration() error = %v", err)
	}
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query advanced sequence: %v", err)
	}
	if nextID != advanced {
		t.Fatalf("re-run migration lowered next_id to %d, want %d", nextID, advanced)
	}
}

func ensureLegacyIDTable(t *testing.T, table string) {
	t.Helper()
	conn, err := db.GetConn(context.Background())
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		id CHAR(20) NOT NULL,
		PRIMARY KEY (id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`, "`"+table+"`")); err != nil {
		t.Fatalf("ensure legacy table %s: %v", table, err)
	}
}

func cleanupLegacyRows(t *testing.T, table string, ids ...string) {
	t.Helper()
	t.Cleanup(func() {
		conn, err := db.GetConn(context.Background())
		if err != nil {
			return
		}
		defer conn.Close()
		for _, id := range ids {
			_, _ = conn.ExecContext(context.Background(),
				fmt.Sprintf("DELETE FROM `%s` WHERE id = ?", table), id)
		}
	})
}

func TestPhase5MigrationSeed1000ThenGetIDReturns1001(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	ensureLegacyIDTable(t, "crocodile_task")
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT IGNORE INTO crocodile_task (id) VALUES ('1000')"); err != nil {
		_ = conn.Close()
		t.Fatalf("insert legacy id 1000: %v", err)
	}
	_ = conn.Close()
	cleanupLegacyRows(t, "crocodile_task", "1000")

	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() second error = %v", err)
	}
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		_ = conn.Close()
		t.Fatalf("query seeded sequence: %v", err)
	}
	_ = conn.Close()
	if nextID != 1001 {
		t.Fatalf("seeded next_id = %d, want 1001 (1000 + 1)", nextID)
	}

	first, err := utils.GetID(ctx)
	if err != nil || first != "1001" {
		t.Fatalf("first GetID() = %q, %v; want \"1001\", nil", first, err)
	}
	second, err := utils.GetID(ctx)
	if err != nil || second != "1002" {
		t.Fatalf("second GetID() = %q, %v; want \"1002\", nil", second, err)
	}
	third, err := utils.GetID(ctx)
	if err != nil || third != "1003" {
		t.Fatalf("third GetID() = %q, %v; want \"1003\", nil", third, err)
	}
	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() third error = %v", err)
	}
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		_ = conn.Close()
		t.Fatalf("query sequence after allocations: %v", err)
	}
	_ = conn.Close()
	if nextID != 1004 {
		t.Fatalf("next_id after three allocations = %d, want 1004", nextID)
	}
}

func TestPhase5SeedIDSequenceConcurrentInitialization(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	ensureLegacyIDTable(t, "crocodile_task")
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT IGNORE INTO crocodile_task (id) VALUES ('1000')"); err != nil {
		_ = conn.Close()
		t.Fatalf("insert legacy id 1000: %v", err)
	}
	_ = conn.Close()
	cleanupLegacyRows(t, "crocodile_task", "1000")

	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}

	runConcurrentSeed := func() {
		const workers = 4
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c, err := db.GetConn(ctx)
				if err != nil {
					errCh <- err
					return
				}
				defer c.Close()
				if err := seedIDSequence(ctx, c); err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent seedIDSequence() error = %v", err)
		}
	}

	// An already advanced sequence must never be overwritten by a stale scan of
	// historical max (=1000).
	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() advance error = %v", err)
	}
	if _, err := conn.ExecContext(ctx,
		"UPDATE crocodile_id_sequence SET next_id = 5000 WHERE name = 'global'"); err != nil {
		_ = conn.Close()
		t.Fatalf("advance sequence: %v", err)
	}
	_ = conn.Close()
	runConcurrentSeed()

	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() check error = %v", err)
	}
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		_ = conn.Close()
		t.Fatalf("query advanced sequence: %v", err)
	}
	_ = conn.Close()
	if nextID != 5000 {
		t.Fatalf("concurrent seed lowered advanced next_id to %d, want 5000", nextID)
	}

	// Both instances race to initialize a missing row; both must succeed and
	// agree on the seeded value.
	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() delete error = %v", err)
	}
	if _, err := conn.ExecContext(ctx,
		"DELETE FROM crocodile_id_sequence WHERE name = 'global'"); err != nil {
		_ = conn.Close()
		t.Fatalf("delete sequence row: %v", err)
	}
	_ = conn.Close()
	runConcurrentSeed()

	conn, err = db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() final error = %v", err)
	}
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		_ = conn.Close()
		t.Fatalf("query concurrently seeded sequence: %v", err)
	}
	_ = conn.Close()
	if nextID != 1001 {
		t.Fatalf("concurrently seeded next_id = %d, want 1001", nextID)
	}
}

func TestPhase5MigrationConcurrentWithGetID(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	ensureLegacyIDTable(t, "crocodile_task")
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT IGNORE INTO crocodile_task (id) VALUES ('1000')"); err != nil {
		_ = conn.Close()
		t.Fatalf("insert legacy id 1000: %v", err)
	}
	_ = conn.Close()
	cleanupLegacyRows(t, "crocodile_task", "1000")

	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}

	const allocations = 200
	var wg sync.WaitGroup
	idCh := make(chan string, allocations)
	errCh := make(chan error, allocations+1)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < allocations; i++ {
			id, err := utils.GetID(ctx)
			if err != nil {
				errCh <- err
				return
			}
			idCh <- id
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			if err := ApplyPhase5Migration(ctx); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Wait()
	close(idCh)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent migration/GetID error = %v", err)
	}

	seen := make(map[string]bool, allocations)
	for id := range idCh {
		if !testTaskIDPattern.MatchString(id) {
			t.Fatalf("GetID() returned invalid id %q", id)
		}
		if seen[id] {
			t.Fatalf("concurrent migration/GetID produced duplicate id %q", id)
		}
		seen[id] = true
	}
	if len(seen) != allocations {
		t.Fatalf("allocated %d unique ids, want %d", len(seen), allocations)
	}
	for n := 1001; n <= 1000+allocations; n++ {
		if !seen[fmt.Sprintf("%d", n)] {
			t.Fatalf("missing expected id %d", n)
		}
	}
}

func TestPhase5MigrationRejectsOverflowLegacyID(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	ensureLegacyIDTable(t, "crocodile_task")
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	overflowID := "9223372036854775808"
	if _, err := conn.ExecContext(ctx,
		"INSERT IGNORE INTO crocodile_task (id) VALUES (?)", overflowID); err != nil {
		_ = conn.Close()
		t.Fatalf("insert overflow legacy id: %v", err)
	}
	_ = conn.Close()
	cleanupLegacyRows(t, "crocodile_task", overflowID)

	err = ApplyPhase5Migration(ctx)
	if err == nil {
		t.Fatal("ApplyPhase5Migration() with >int64 legacy id unexpectedly succeeded")
	}
	if !strings.Contains(err.Error(), "exceeds int64 max") {
		t.Fatalf("ApplyPhase5Migration() error = %v, want overflow failure", err)
	}
}

func TestPhase5MigrationSeedsMaxAcrossAllLegacyTables(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	tables := []struct {
		name string
		id   string
	}{
		{"crocodile_task", "10"},
		{"crocodile_host", "20"},
		{"crocodile_user", "30"},
		{"crocodile_hostgroup", "40"},
	}
	for _, tc := range tables {
		ensureLegacyIDTable(t, tc.name)
		conn, err := db.GetConn(ctx)
		if err != nil {
			t.Fatalf("db.GetConn() error = %v", err)
		}
		if _, err := conn.ExecContext(ctx,
			fmt.Sprintf("INSERT IGNORE INTO `%s` (id) VALUES (?)", tc.name), tc.id); err != nil {
			_ = conn.Close()
			t.Fatalf("insert legacy id %s into %s: %v", tc.id, tc.name, err)
		}
		_ = conn.Close()
		cleanupLegacyRows(t, tc.name, tc.id)
	}
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() check error = %v", err)
	}
	defer conn.Close()
	var nextID uint64
	if err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM crocodile_id_sequence WHERE name = 'global'").Scan(&nextID); err != nil {
		t.Fatalf("query seeded sequence: %v", err)
	}
	if nextID != 41 {
		t.Fatalf("seeded next_id = %d, want 41 (max 40 across four legacy tables + 1)", nextID)
	}
}

func TestPhase5MigrationFailsClosedOnIncompatibleExistingTable(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	conn, err := db.GetConn(ctx)
	if err != nil {
		t.Fatalf("db.GetConn() error = %v", err)
	}
	// Simulate an old draft table with a non-binary idempotency_key column.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE crocodile_task_execution (
		root_execution_id VARCHAR(64) NOT NULL PRIMARY KEY,
		idempotency_key VARCHAR(191) NOT NULL
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`); err != nil {
		_ = conn.Close()
		t.Fatalf("create malformed table: %v", err)
	}
	_ = conn.Close()

	if err := ApplyPhase5Migration(ctx); err == nil {
		t.Fatal("ApplyPhase5Migration() = nil, want schema verification failure")
	}
}

func newTestRoot(t *testing.T, taskID string, trigger TriggerType, requestID string, planTimeMs int64) *RootExecution {
	t.Helper()
	key, rootID, err := BuildRootIdentity(RootKey{
		TaskID:     taskID,
		Trigger:    trigger,
		RequestID:  requestID,
		PlanTimeMs: planTimeMs,
	})
	if err != nil {
		t.Fatalf("BuildRootIdentity() error = %v", err)
	}
	now := time.Now().UnixMilli()
	return &RootExecution{
		RootExecutionID:     rootID,
		TaskID:              taskID,
		Trigger:             trigger,
		PlanTimeMs:          planTimeMs,
		RequestID:           requestID,
		IdempotencyKey:      key,
		SnapshotID:          "snap-1",
		TaskVersion:         1,
		ShardID:             1,
		Status:              RootPending,
		ConcurrencyPolicy:   PolicySkip,
		ConcurrencyDecision: "started",
		CreatedAt:           now,
		UpdatedAt:           now,
	}
}

func TestPhase5RepositoriesOnRealMySQL(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}

	rootRepo := NewMySQLRootExecutionRepo()
	nodeRepo := NewMySQLNodeExecutionRepo()
	fenceRepo := NewMySQLShardFenceRepo()

	// Root insert/get/idempotency-key read and binary exactness.
	requestIDs := []string{"Abc", "abc", "a b", "a  b", "a ", " a", "é", "e\u0301"}
	rootByKey := make(map[string]string, len(requestIDs))
	seenRootIDs := make(map[string]string, len(requestIDs)+1)
	for _, rid := range requestIDs {
		root := newTestRoot(t, "123", TriggerManual, rid, 0)
		if err := rootRepo.Insert(ctx, root); err != nil {
			t.Fatalf("Insert(root requestID=%q) error = %v", rid, err)
		}
		got, err := rootRepo.Get(ctx, root.RootExecutionID)
		if err != nil {
			t.Fatalf("Get(%s) error = %v", root.RootExecutionID, err)
		}
		if got.RootExecutionID != root.RootExecutionID || string(got.IdempotencyKey) != string(root.IdempotencyKey) ||
			got.RequestID != rid || got.TaskID != "123" || got.Trigger != TriggerManual {
			t.Fatalf("Get(%s) = %+v, want root %+v", root.RootExecutionID, got, root)
		}
		byKey, err := rootRepo.GetByIdempotencyKey(ctx, root.IdempotencyKey)
		if err != nil {
			t.Fatalf("GetByIdempotencyKey(requestID=%q) error = %v", rid, err)
		}
		if byKey.RootExecutionID != root.RootExecutionID {
			t.Fatalf("GetByIdempotencyKey(requestID=%q) returned %s, want %s",
				rid, byKey.RootExecutionID, root.RootExecutionID)
		}
		rootByKey[rid] = root.RootExecutionID
		if prev, dup := seenRootIDs[root.RootExecutionID]; dup {
			t.Fatalf("root id collision between %q and %q", prev, rid)
		}
		seenRootIDs[root.RootExecutionID] = rid
	}
	// Same RequestID with duplicate key must conflict.
	dup := newTestRoot(t, "123", TriggerManual, "Abc", 0)
	if err := rootRepo.Insert(ctx, dup); !errors.Is(err, ErrIdempotencyKeyConflict) {
		t.Fatalf("duplicate idempotency insert error = %v, want ErrIdempotencyKeyConflict", err)
	}

	// Auto and API identity must be isolated even with same TaskID/PlanTimeMs.
	autoRoot := newTestRoot(t, "123", TriggerAuto, "", 1000)
	if err := rootRepo.Insert(ctx, autoRoot); err != nil {
		t.Fatalf("Insert(auto root) error = %v", err)
	}
	if autoRoot.RootExecutionID == rootByKey["Abc"] {
		t.Fatal("auto root id collides with API root id")
	}
	autoGot, err := rootRepo.GetByIdempotencyKey(ctx, autoRoot.IdempotencyKey)
	if err != nil || autoGot.RootExecutionID != autoRoot.RootExecutionID {
		t.Fatalf("GetByIdempotencyKey(auto) = %+v, %v", autoGot, err)
	}
	if err := rootRepo.Insert(ctx, newTestRoot(t, "123", TriggerAuto, "", 1000)); !errors.Is(err, ErrIdempotencyKeyConflict) {
		t.Fatalf("duplicate auto insert error = %v, want ErrIdempotencyKeyConflict", err)
	}

	// Root identity mismatch and invalid TaskID must fail before DB write.
	bad := newTestRoot(t, "123", TriggerManual, "bad-root", 0)
	bad.RootExecutionID = "R-0000000000000000000000000000000000000000"
	if err := rootRepo.Insert(ctx, bad); !errors.Is(err, ErrRootIdentityMismatch) {
		t.Fatalf("mismatched root error = %v, want ErrRootIdentityMismatch", err)
	}
	badTask := newTestRoot(t, "123", TriggerManual, "bad-task", 0)
	badTask.TaskID = "123 " // explicit trailing space must fail closed
	if err := rootRepo.Insert(ctx, badTask); !errors.Is(err, ErrInvalidTaskID) {
		t.Fatalf("invalid task id error = %v, want ErrInvalidTaskID", err)
	}

	// Transaction rollback boundary.
	err = WithMasterTx(ctx, func(tx *sql.Tx) error {
		rollbackRoot := newTestRoot(t, "123", TriggerManual, "rollback", 0)
		if err := rootRepo.InsertTx(ctx, tx, rollbackRoot); err != nil {
			return err
		}
		return errors.New("force rollback")
	})
	if err == nil {
		t.Fatal("WithMasterTx() error = nil, want forced rollback error")
	}
	if _, err := rootRepo.GetByIdempotencyKey(ctx, mustKey(t, RootKey{
		TaskID: "123", Trigger: TriggerManual, RequestID: "rollback",
	})); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rolled back root lookup error = %v, want ErrNotFound", err)
	}

	// Node shared ledger: unique path, lookup by path, deterministic list.
	now := time.Now().UnixMilli()
	n1 := &NodeExecution{
		NodeExecutionID: "N-0001", RootExecutionID: autoRoot.RootExecutionID,
		NodePath: "/", NodeRetrySeq: 0, SnapshotID: "snap-1", TaskID: "123",
		Role: NodeRoleMaster, ShardID: 1, Status: NodePending, CreatedAt: now, UpdatedAt: now,
	}
	n2 := &NodeExecution{
		NodeExecutionID: "N-0002", RootExecutionID: autoRoot.RootExecutionID,
		NodePath: "/master", NodeRetrySeq: 0, SnapshotID: "snap-1", TaskID: "123",
		Role: NodeRoleParent, ShardID: 1, Status: NodeRunning, CreatedAt: now, UpdatedAt: now,
	}
	if err := nodeRepo.Insert(ctx, n1); err != nil {
		t.Fatalf("Insert(node1) error = %v", err)
	}
	if err := nodeRepo.Insert(ctx, n2); err != nil {
		t.Fatalf("Insert(node2) error = %v", err)
	}
	gotNode, err := nodeRepo.GetByPath(ctx, autoRoot.RootExecutionID, "/master", 0)
	if err != nil || gotNode.NodeExecutionID != "N-0002" {
		t.Fatalf("GetByPath() = %+v, %v", gotNode, err)
	}
	if err := nodeRepo.Insert(ctx, &NodeExecution{
		NodeExecutionID: "N-0003", RootExecutionID: autoRoot.RootExecutionID,
		NodePath: "/master", NodeRetrySeq: 0, SnapshotID: "snap-1", TaskID: "123",
		Role: NodeRoleParent, ShardID: 1, Status: NodePending, CreatedAt: now, UpdatedAt: now,
	}); !errors.Is(err, ErrNodePathConflict) {
		t.Fatalf("duplicate node path error = %v, want ErrNodePathConflict", err)
	}
	// Same path with a new retry sequence is allowed.
	if err := nodeRepo.Insert(ctx, &NodeExecution{
		NodeExecutionID: "N-0004", RootExecutionID: autoRoot.RootExecutionID,
		NodePath: "/master", NodeRetrySeq: 1, SnapshotID: "snap-1", TaskID: "123",
		Role: NodeRoleParent, ShardID: 1, Status: NodePending, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("Insert(node retry seq 1) error = %v", err)
	}
	nodes, err := nodeRepo.ListByRoot(ctx, autoRoot.RootExecutionID)
	if err != nil {
		t.Fatalf("ListByRoot() error = %v", err)
	}
	wantOrder := []string{"N-0001", "N-0002", "N-0004"}
	gotOrder := make([]string, 0, len(nodes))
	for _, n := range nodes {
		gotOrder = append(gotOrder, n.NodeExecutionID)
	}
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("ListByRoot order = %v, want %v", gotOrder, wantOrder)
	}

	// Fencing token activation / CAS / lock-and-check.
	activated, err := fenceRepo.Activate(ctx, 1, 10, "node-a", "instance-a")
	if err != nil || !activated {
		t.Fatalf("Activate(1,10) = %v, %v; want true, nil", activated, err)
	}
	if activated, err = fenceRepo.Activate(ctx, 1, 10, "node-a", "instance-a"); err != nil || !activated {
		t.Fatalf("Activate(1,10) same owner confirmation = %v, %v; want true, nil", activated, err)
	}
	if activated, err = fenceRepo.Activate(ctx, 1, 10, "node-b", "instance-b"); err != nil || activated {
		t.Fatalf("Activate(1,10) different owner = %v, %v; want false, nil", activated, err)
	}
	if activated, err = fenceRepo.Activate(ctx, 1, 9, "node-b", "instance-b"); err != nil || activated {
		t.Fatalf("Activate(1,9 stale) = %v, %v; want false, nil", activated, err)
	}
	fence, err := fenceRepo.Get(ctx, 1)
	if err != nil || fence.CurrentToken != 10 || fence.OwnerNodeID != "node-a" {
		t.Fatalf("Get(fence 1) = %+v, %v", fence, err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return fenceRepo.LockAndCheck(ctx, tx, 1, 10)
	}); err != nil {
		t.Fatalf("LockAndCheck(10) error = %v", err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return fenceRepo.LockAndCheck(ctx, tx, 1, 9)
	}); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("LockAndCheck(9) error = %v, want ErrStaleFencingToken", err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return fenceRepo.LockAndCheck(ctx, tx, 1, 11)
	}); !errors.Is(err, ErrTokenNotActive) {
		t.Fatalf("LockAndCheck(11) error = %v, want ErrTokenNotActive", err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return fenceRepo.LockAndCheck(ctx, tx, 99, 1)
	}); !errors.Is(err, ErrTokenNotActive) {
		t.Fatalf("LockAndCheck(missing shard) error = %v, want ErrTokenNotActive", err)
	}
	if activated, err = fenceRepo.Activate(ctx, 1, 11, "node-b", "instance-b"); err != nil || !activated {
		t.Fatalf("Activate(1,11) = %v, %v; want true, nil", activated, err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return fenceRepo.LockAndCheck(ctx, tx, 1, 10)
	}); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("LockAndCheck(10 after 11) error = %v, want ErrStaleFencingToken", err)
	}
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		return fenceRepo.LockAndCheck(ctx, tx, 1, 11)
	}); err != nil {
		t.Fatalf("LockAndCheck(11) error = %v", err)
	}
}

func mustKey(t *testing.T, k RootKey) []byte {
	t.Helper()
	key, err := EncodeIdempotencyKeyV1(k)
	if err != nil {
		t.Fatalf("EncodeIdempotencyKeyV1() error = %v", err)
	}
	return key
}
