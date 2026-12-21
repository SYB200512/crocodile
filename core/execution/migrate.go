package execution

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/labulaka521/crocodile/sql/migrations"
)

const (
	idSequenceTable = "crocodile_id_sequence"
	idSequenceName  = "global"
	idSequenceMaxID = uint64(math.MaxInt64)
)

// legacyIDTables are the tables whose historical primary keys must never be
// reissued by the new MySQL sequence. They are scanned when seeding next_id.
var legacyIDTables = []string{
	"crocodile_task",
	"crocodile_host",
	"crocodile_user",
	"crocodile_hostgroup",
}

type requiredTableColumns struct {
	table   string
	columns []string
}

var phase5RequiredColumns = []requiredTableColumns{
	{
		table: "crocodile_task_execution",
		columns: []string{
			"root_execution_id", "task_id", "trigger_type", "plan_time_ms", "request_id",
			"idempotency_key", "request_digest", "request_digest_version", "snapshot_id",
			"task_version", "shard_id", "status", "concurrency_policy", "concurrency_decision",
			"blocking_root_execution_id", "queue_seq", "skipped_reason", "cancel_requested",
			"cancel_requested_at", "cancel_reason", "retry_kind", "retry_of_root_execution_id",
			"retry_of_node_execution_id", "retry_reason", "compensate_of_root_execution_id",
			"expected_node_count", "result_code", "result_summary", "last_error",
			"created_at", "started_at", "finished_at", "updated_at",
		},
	},
	{
		table: "crocodile_node_execution",
		columns: []string{
			"node_execution_id", "root_execution_id", "node_path", "node_retry_seq",
			"snapshot_id", "task_id", "role", "shard_id", "status", "dispatch_attempt",
			"dispatch_uncertain", "execution_token", "owner", "worker_id", "worker_run_id",
			"lease_expire_at", "cancel_requested", "cancel_requested_at", "cancel_reason",
			"result_code", "result_summary", "output_ref", "last_error",
			"retry_of_node_execution_id", "created_at", "dispatched_at", "started_at",
			"finished_at", "updated_at",
		},
	},
	{
		table:   "crocodile_shard_fence",
		columns: []string{"shard_id", "current_token", "owner_node_id", "owner_instance", "activated_at", "updated_at"},
	},
	{
		table:   "crocodile_task_lock",
		columns: []string{"task_id", "updated_at"},
	},
	{
		table:   idSequenceTable,
		columns: []string{"name", "next_id", "updated_at"},
	},
	{
		table: "crocodile_execution_snapshot",
		columns: []string{
			"snapshot_id", "root_execution_id", "task_id", "task_version",
			"node_versions_json", "config_json", "source_snapshot_id", "created_at",
		},
	},
	{
		table:   writeProbeTable,
		columns: []string{"probe_id", "probe_value", "updated_at"},
	},
}

// ApplyPhase5Migration applies all embedded phase 5 migrations on the
// configured writable MySQL primary and verifies the resulting schema.
func ApplyPhase5Migration(ctx context.Context) error {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return ApplyPhase5MigrationOnConn(ctx, conn)
}

// ApplyPhase5MigrationOnConn applies and verifies all embedded migrations using
// conn. Files are applied in lexicographic order (forward-only). Callers must
// provide a writable MySQL primary connection.
func ApplyPhase5MigrationOnConn(ctx context.Context, conn *sql.Conn) error {
	entries, err := fs.ReadDir(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("execution: read embedded migrations: %w", err)
	}
	var files []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		files = append(files, entry.Name())
	}
	if len(files) == 0 {
		return fmt.Errorf("execution: no embedded SQL migration files found")
	}
	sort.Strings(files)
	if err := acquireMigrationLock(ctx, conn); err != nil {
		return err
	}
	defer releaseMigrationLock(conn)
	for _, name := range files {
		content, err := migrations.FS.ReadFile(name)
		if err != nil {
			return fmt.Errorf("execution: read migration %s: %w", name, err)
		}
		for i, stmt := range splitSQLStatements(string(content)) {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("execution: migration %s statement %d failed: %w", name, i+1, err)
			}
		}
	}
	if err := ensureLogCompatibility(ctx, conn); err != nil {
		return err
	}
	if err := ensureTaskVersionColumn(ctx, conn); err != nil {
		return err
	}
	if err := ensureCronFingerprintColumn(ctx, conn); err != nil {
		return err
	}
	if err := seedIDSequence(ctx, conn); err != nil {
		return err
	}
	return VerifyPhase5SchemaOnConn(ctx, conn)
}

const phase5MigrationLockName = "crocodile_phase5_migration"
const phase5MigrationLockTimeoutSeconds = 60

// acquireMigrationLock 使用 MySQL 命名锁串行化多实例同时启动时的迁移/兼容
// 检查，避免并发 DDL、字段补全或序列 seed 互相竞争；连接断开时锁自动释放。
func acquireMigrationLock(ctx context.Context, conn *sql.Conn) error {
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)",
		phase5MigrationLockName, phase5MigrationLockTimeoutSeconds).Scan(&got); err != nil {
		return storeUnavailable("acquire phase5 migration lock", err)
	}
	if !got.Valid || got.Int64 != 1 {
		return fmt.Errorf("execution: acquire phase5 migration lock timeout")
	}
	return nil
}

func releaseMigrationLock(conn *sql.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = conn.ExecContext(ctx, "SELECT RELEASE_LOCK(?)", phase5MigrationLockName)
}

// VerifyPhase5Schema 在已配置的 MySQL 主库连接上校验第五阶段所需表、列、
// 索引与兼容字段，不做任何变更；供 Worker 启动与运行期 fail-closed 自检复用。
func VerifyPhase5Schema(ctx context.Context) error {
	conn, err := acquireMasterConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return VerifyPhase5SchemaOnConn(ctx, conn)
}

// seedIDSequence initialises crocodile_id_sequence above every existing
// legal TaskID-format primary key so newly generated IDs cannot collide with
// historical snowflake IDs. Illegal historical IDs are ignored; numeric IDs
// outside the positive int64 range fail closed instead of silently
// overflowing. Seeding only ever raises next_id (never lowers it), so
// concurrent migrations or runtime allocations cannot be overwritten.
func seedIDSequence(ctx context.Context, conn *sql.Conn) error {
	var highest uint64
	for _, table := range legacyIDTables {
		exists, err := tableExists(ctx, conn, table)
		if err != nil {
			return err
		}
		if !exists {
			continue
		}
		var overflowID string
		overflowQuery := fmt.Sprintf(
			"SELECT id FROM `%s` WHERE id REGEXP '^[0-9]+$' AND CAST(id AS UNSIGNED) > ? LIMIT 1",
			table,
		)
		err = conn.QueryRowContext(ctx, overflowQuery, idSequenceMaxID).Scan(&overflowID)
		if err == nil {
			return fmt.Errorf("execution: legacy id %q in table %s exceeds int64 max; migration failed closed", overflowID, table)
		}
		if err != sql.ErrNoRows {
			return storeUnavailable("seed id sequence check overflow "+table, err)
		}
		query := fmt.Sprintf(
			"SELECT COALESCE(MAX(CAST(id AS UNSIGNED)), 0) FROM `%s` WHERE id REGEXP '^[1-9][0-9]{0,18}$' AND CAST(id AS UNSIGNED) <= ?",
			table,
		)
		var maxID uint64
		if err := conn.QueryRowContext(ctx, query, idSequenceMaxID).Scan(&maxID); err != nil {
			return storeUnavailable("seed id sequence scan "+table, err)
		}
		if maxID > highest {
			highest = maxID
		}
	}
	nextID := highest + 1
	now := time.Now().Unix()
	// Single atomic upsert: assignments are evaluated left to right, so
	// updated_at reads the pre-update next_id and next_id only ever advances.
	const seedSQL = "INSERT INTO `crocodile_id_sequence` (name, next_id, updated_at) VALUES (?, ?, ?) " +
		"ON DUPLICATE KEY UPDATE updated_at = IF(next_id < ?, ?, updated_at), next_id = IF(next_id < ?, ?, next_id)"
	if _, err := conn.ExecContext(ctx, seedSQL,
		idSequenceName, nextID, now, nextID, now, nextID, nextID); err != nil {
		return storeUnavailable("seed id sequence upsert", err)
	}
	return nil
}

// VerifyPhase5SchemaOnConn checks the required tables, binary idempotency key
// column, unique indexes and legacy log extension. Any mismatch fails closed.
func VerifyPhase5SchemaOnConn(ctx context.Context, conn *sql.Conn) error {
	requiredTables := []string{
		"crocodile_task_execution",
		"crocodile_node_execution",
		"crocodile_shard_fence",
		"crocodile_task_lock",
		idSequenceTable,
		"crocodile_execution_snapshot",
		writeProbeTable,
	}
	for _, table := range requiredTables {
		ok, err := tableExists(ctx, conn, table)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("execution: schema verification failed: table %s is missing", table)
		}
	}
	for _, spec := range phase5RequiredColumns {
		if err := checkRequiredColumns(ctx, conn, spec.table, spec.columns); err != nil {
			return err
		}
	}
	var probeCount int
	if err := conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM `"+writeProbeTable+"` WHERE probe_id = ?", writeProbeID).Scan(&probeCount); err != nil {
		return storeUnavailable("verify write probe row", err)
	}
	if probeCount != 1 {
		return fmt.Errorf("execution: schema verification failed: write probe row %s is missing", writeProbeID)
	}

	if err := checkColumn(ctx, conn, "crocodile_task_execution", "idempotency_key", "varbinary", 640, "NO"); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_task_execution", "PRIMARY", true, []string{"root_execution_id"}); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_task_execution", "uk_root_idempotency", true, []string{"idempotency_key"}); err != nil {
		return err
	}
	for _, idx := range []string{
		"idx_root_status", "idx_root_request", "idx_root_shard_status",
		"idx_root_retry_of", "idx_root_retry_node",
	} {
		if err := indexNameExists(ctx, conn, "crocodile_task_execution", idx); err != nil {
			return err
		}
	}

	if err := ValidateTaskIDColumn(ctx, conn, "crocodile_task_execution", "task_id"); err != nil {
		return err
	}
	if err := ValidateTaskIDColumn(ctx, conn, "crocodile_node_execution", "task_id"); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_node_execution", "PRIMARY", true, []string{"node_execution_id"}); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_node_execution", "uk_node_path", true,
		[]string{"root_execution_id", "node_path", "node_retry_seq"}); err != nil {
		return err
	}
	for _, idx := range []string{
		"idx_node_root_status", "idx_node_lease", "idx_node_worker_status",
		"idx_node_task", "idx_node_retry_of",
	} {
		if err := indexNameExists(ctx, conn, "crocodile_node_execution", idx); err != nil {
			return err
		}
	}

	if err := checkIndex(ctx, conn, "crocodile_shard_fence", "PRIMARY", true, []string{"shard_id"}); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, "crocodile_shard_fence", "current_token", "bigint", 0, "NO"); err != nil {
		return err
	}
	if err := checkColumnType(ctx, conn, "crocodile_shard_fence", "current_token", "bigint unsigned"); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_task_lock", "PRIMARY", true, []string{"task_id"}); err != nil {
		return err
	}

	if err := checkColumn(ctx, conn, idSequenceTable, "name", "varchar", 64, "NO"); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, idSequenceTable, "next_id", "bigint", 0, "NO"); err != nil {
		return err
	}
	if err := checkColumnType(ctx, conn, idSequenceTable, "next_id", "bigint unsigned"); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, idSequenceTable, "PRIMARY", true, []string{"name"}); err != nil {
		return err
	}
	var nextID uint64
	err := conn.QueryRowContext(ctx,
		"SELECT next_id FROM `crocodile_id_sequence` WHERE name = ?", idSequenceName).Scan(&nextID)
	if err == sql.ErrNoRows {
		return fmt.Errorf("execution: schema verification failed: crocodile_id_sequence row %q is missing", idSequenceName)
	}
	if err != nil {
		return storeUnavailable("verify id sequence row", err)
	}
	if nextID == 0 {
		return fmt.Errorf("execution: schema verification failed: crocodile_id_sequence row %q has next_id=0", idSequenceName)
	}

	if err := checkColumn(ctx, conn, "crocodile_execution_snapshot", "snapshot_id", "varchar", 64, "NO"); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, "crocodile_execution_snapshot", "root_execution_id", "varchar", 64, "NO"); err != nil {
		return err
	}
	if err := ValidateTaskIDColumn(ctx, conn, "crocodile_execution_snapshot", "task_id"); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, "crocodile_execution_snapshot", "task_version", "bigint", 0, "NO"); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, "crocodile_execution_snapshot", "node_versions_json", "json", 0, "NO"); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, "crocodile_execution_snapshot", "config_json", "mediumblob", 0, "NO"); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, "crocodile_execution_snapshot", "source_snapshot_id", "varchar", 64, "NO"); err != nil {
		return err
	}
	if err := checkColumn(ctx, conn, "crocodile_execution_snapshot", "created_at", "bigint", 0, "NO"); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_execution_snapshot", "PRIMARY", true, []string{"snapshot_id"}); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_execution_snapshot", "uk_snapshot_root", true, []string{"root_execution_id"}); err != nil {
		return err
	}
	if err := checkIndex(ctx, conn, "crocodile_execution_snapshot", "idx_snapshot_source", false, []string{"source_snapshot_id"}); err != nil {
		return err
	}

	taskExists, err := tableExists(ctx, conn, "crocodile_task")
	if err != nil {
		return err
	}
	if taskExists {
		hasVersion, err := columnExists(ctx, conn, "crocodile_task", "version")
		if err != nil {
			return err
		}
		if !hasVersion {
			return fmt.Errorf("execution: schema verification failed: crocodile_task.version is missing")
		}
		if err := checkColumn(ctx, conn, "crocodile_task", "version", "bigint", 0, "NO"); err != nil {
			return err
		}
		if err := indexNameExists(ctx, conn, "crocodile_task", "PRIMARY"); err != nil {
			return err
		}
	}

	logExists, err := tableExists(ctx, conn, "crocodile_log")
	if err != nil {
		return err
	}
	if logExists {
		ok, err := columnExists(ctx, conn, "crocodile_log", "root_execution_id")
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("execution: schema verification failed: crocodile_log.root_execution_id is missing")
		}
		if err := indexNameExists(ctx, conn, "crocodile_log", "idx_log_root"); err != nil {
			return err
		}
	}
	return nil
}

// ValidateTaskIDColumn verifies that a persisted task_id column still uses the
// legacy CHAR(20) contract. It intentionally does not normalize/trim values.
func ValidateTaskIDColumn(ctx context.Context, conn *sql.Conn, table, column string) error {
	var (
		dataType  string
		maxLength sql.NullInt64
		nullable  string
	)
	err := conn.QueryRowContext(ctx,
		`SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
		 FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
		table, column).Scan(&dataType, &maxLength, &nullable)
	if err == sql.ErrNoRows {
		return fmt.Errorf("execution: schema verification failed: column %s.%s is missing", table, column)
	}
	if err != nil {
		return storeUnavailable("verify task_id column", err)
	}
	if strings.ToLower(dataType) != "char" || !maxLength.Valid || maxLength.Int64 != 20 || nullable != "NO" {
		return fmt.Errorf("execution: schema verification failed: %s.%s must be CHAR(20) NOT NULL, got %s(%d) nullable=%s",
			table, column, dataType, maxLength.Int64, nullable)
	}
	return nil
}

// ensureTaskVersionColumn adds crocodile_task.version (BIGINT NOT NULL DEFAULT 1)
// when the legacy task table already exists. Historical rows receive version 1,
// which is the frozen compatibility baseline. Fresh installs already create the
// column through sql/task.sql, so this is a no-op there.
func ensureTaskVersionColumn(ctx context.Context, conn *sql.Conn) error {
	exists, err := tableExists(ctx, conn, "crocodile_task")
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	hasColumn, err := columnExists(ctx, conn, "crocodile_task", "version")
	if err != nil {
		return err
	}
	if hasColumn {
		return nil
	}
	if _, err := conn.ExecContext(ctx,
		"ALTER TABLE crocodile_task ADD COLUMN version BIGINT NOT NULL DEFAULT 1 COMMENT '任务定义版本，每次有效修改+1'"); err != nil {
		return fmt.Errorf("execution: alter crocodile_task add version: %w", err)
	}
	return nil
}

// ensureCronFingerprintColumn adds crocodile_task_execution.cron_fingerprint
// when the phase-5 root table already exists. Historical rows keep '' (unknown),
// which makes misfire recovery fall back to the conservative task-version check.
// Fresh installs already create the column through
// sql/migrations/001_phase5_execution_base.sql, so this is a no-op there.
func ensureCronFingerprintColumn(ctx context.Context, conn *sql.Conn) error {
	exists, err := tableExists(ctx, conn, "crocodile_task_execution")
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	hasColumn, err := columnExists(ctx, conn, "crocodile_task_execution", "cron_fingerprint")
	if err != nil {
		return err
	}
	if hasColumn {
		return nil
	}
	if _, err := conn.ExecContext(ctx,
		"ALTER TABLE crocodile_task_execution ADD COLUMN cron_fingerprint VARCHAR(20) NOT NULL DEFAULT '' COMMENT '创建时任务 Cron 指纹（misfire 恢复判定用，空=历史行）'"); err != nil {
		return fmt.Errorf("execution: alter crocodile_task_execution add cron_fingerprint: %w", err)
	}
	return nil
}

func ensureLogCompatibility(ctx context.Context, conn *sql.Conn) error {
	exists, err := tableExists(ctx, conn, "crocodile_log")
	if err != nil {
		return err
	}
	if !exists {
		// Install flow may run before legacy tables exist; re-running migration
		// after installation will extend crocodile_log.
		return nil
	}
	hasColumn, err := columnExists(ctx, conn, "crocodile_log", "root_execution_id")
	if err != nil {
		return err
	}
	if !hasColumn {
		if _, err := conn.ExecContext(ctx,
			"ALTER TABLE crocodile_log ADD COLUMN root_execution_id VARCHAR(64) NOT NULL DEFAULT ''"); err != nil {
			return fmt.Errorf("execution: alter crocodile_log add root_execution_id: %w", err)
		}
	}
	hasIndex, err := indexExists(ctx, conn, "crocodile_log", "idx_log_root")
	if err != nil {
		return err
	}
	if !hasIndex {
		if _, err := conn.ExecContext(ctx,
			"ALTER TABLE crocodile_log ADD KEY idx_log_root (root_execution_id)"); err != nil {
			return fmt.Errorf("execution: alter crocodile_log add idx_log_root: %w", err)
		}
	}
	return nil
}

func tableExists(ctx context.Context, conn *sql.Conn, table string) (bool, error) {
	var count int
	err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.TABLES
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, table).Scan(&count)
	if err != nil {
		return false, storeUnavailable("check table existence", err)
	}
	return count > 0, nil
}

func columnExists(ctx context.Context, conn *sql.Conn, table, column string) (bool, error) {
	var count int
	err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`, table, column).Scan(&count)
	if err != nil {
		return false, storeUnavailable("check column existence", err)
	}
	return count > 0, nil
}

func checkRequiredColumns(ctx context.Context, conn *sql.Conn, table string, required []string) error {
	rows, err := conn.QueryContext(ctx,
		`SELECT COLUMN_NAME FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, table)
	if err != nil {
		return storeUnavailable("verify required columns", err)
	}
	defer rows.Close()
	existing := make(map[string]bool, len(required))
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return storeUnavailable("scan required columns", err)
		}
		existing[strings.ToLower(name)] = true
	}
	if err := rows.Err(); err != nil {
		return storeUnavailable("iterate required columns", err)
	}
	var missing []string
	for _, col := range required {
		if !existing[strings.ToLower(col)] {
			missing = append(missing, col)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("execution: schema verification failed: table %s is missing columns %s",
			table, strings.Join(missing, ", "))
	}
	return nil
}

func checkColumn(ctx context.Context, conn *sql.Conn, table, column, dataType string, maxLen int64, nullable string) error {
	var (
		gotType   string
		gotMaxLen sql.NullInt64
		gotNull   string
	)
	err := conn.QueryRowContext(ctx,
		`SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
		 FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
		table, column).Scan(&gotType, &gotMaxLen, &gotNull)
	if err == sql.ErrNoRows {
		return fmt.Errorf("execution: schema verification failed: column %s.%s is missing", table, column)
	}
	if err != nil {
		return storeUnavailable("verify column", err)
	}
	if strings.ToLower(gotType) != dataType || gotNull != nullable {
		return fmt.Errorf("execution: schema verification failed: %s.%s expected %s nullable=%s, got %s nullable=%s",
			table, column, dataType, nullable, gotType, gotNull)
	}
	if maxLen > 0 && (!gotMaxLen.Valid || gotMaxLen.Int64 != maxLen) {
		return fmt.Errorf("execution: schema verification failed: %s.%s expected length %d, got %d",
			table, column, maxLen, gotMaxLen.Int64)
	}
	return nil
}

func checkColumnType(ctx context.Context, conn *sql.Conn, table, column, wantType string) error {
	var got string
	err := conn.QueryRowContext(ctx,
		`SELECT COLUMN_TYPE FROM information_schema.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
		table, column).Scan(&got)
	if err == sql.ErrNoRows {
		return fmt.Errorf("execution: schema verification failed: column %s.%s is missing", table, column)
	}
	if err != nil {
		return storeUnavailable("verify column type", err)
	}
	if strings.ToLower(got) != wantType {
		return fmt.Errorf("execution: schema verification failed: %s.%s expected type %q, got %q",
			table, column, wantType, got)
	}
	return nil
}

func checkIndex(ctx context.Context, conn *sql.Conn, table, index string, unique bool, expectedCols []string) error {
	rows, err := conn.QueryContext(ctx,
		`SELECT NON_UNIQUE, COLUMN_NAME, SUB_PART
		 FROM information_schema.STATISTICS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?
		 ORDER BY SEQ_IN_INDEX`, table, index)
	if err != nil {
		return storeUnavailable("verify index", err)
	}
	defer rows.Close()

	var (
		nonUnique int
		columns   []string
		hasPrefix bool
		found     bool
	)
	for rows.Next() {
		var (
			nu      int
			col     string
			subPart sql.NullInt64
		)
		if err := rows.Scan(&nu, &col, &subPart); err != nil {
			return storeUnavailable("scan index row", err)
		}
		found = true
		nonUnique = nu
		columns = append(columns, col)
		if subPart.Valid && subPart.Int64 > 0 {
			hasPrefix = true
		}
	}
	if err := rows.Err(); err != nil {
		return storeUnavailable("iterate index rows", err)
	}
	if !found {
		return fmt.Errorf("execution: schema verification failed: index %s.%s is missing", table, index)
	}
	if unique && nonUnique != 0 {
		return fmt.Errorf("execution: schema verification failed: index %s.%s must be UNIQUE", table, index)
	}
	if !unique && nonUnique == 0 {
		return fmt.Errorf("execution: schema verification failed: index %s.%s must not be UNIQUE", table, index)
	}
	if hasPrefix {
		return fmt.Errorf("execution: schema verification failed: index %s.%s must not use a prefix length", table, index)
	}
	if len(columns) != len(expectedCols) {
		return fmt.Errorf("execution: schema verification failed: index %s.%s columns=%v, want %v",
			table, index, columns, expectedCols)
	}
	for i := range columns {
		if columns[i] != expectedCols[i] {
			return fmt.Errorf("execution: schema verification failed: index %s.%s columns=%v, want %v",
				table, index, columns, expectedCols)
		}
	}
	return nil
}

func indexNameExists(ctx context.Context, conn *sql.Conn, table, index string) error {
	var count int
	err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.STATISTICS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?`,
		table, index).Scan(&count)
	if err != nil {
		return storeUnavailable("check index existence", err)
	}
	if count == 0 {
		return fmt.Errorf("execution: schema verification failed: index %s.%s is missing", table, index)
	}
	return nil
}

func indexExists(ctx context.Context, conn *sql.Conn, table, index string) (bool, error) {
	var count int
	err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM information_schema.STATISTICS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?`,
		table, index).Scan(&count)
	if err != nil {
		return false, storeUnavailable("check index existence", err)
	}
	return count > 0, nil
}

// splitSQLStatements splits a migration file into top-level statements while
// ignoring line/block comments and semicolons inside quoted literals.
func splitSQLStatements(input string) []string {
	var (
		stmts      []string
		buf        strings.Builder
		i          int
		n          = len(input)
		inSingle   bool
		inDouble   bool
		inBacktick bool
		inLineCmt  bool
		inBlockCmt bool
	)
	flush := func() {
		stmt := strings.TrimSpace(buf.String())
		if stmt != "" {
			stmts = append(stmts, stmt)
		}
		buf.Reset()
	}
	for i < n {
		c := input[i]
		if inLineCmt {
			if c == '\n' {
				inLineCmt = false
				buf.WriteByte(c)
			}
			i++
			continue
		}
		if inBlockCmt {
			if c == '*' && i+1 < n && input[i+1] == '/' {
				inBlockCmt = false
				i += 2
				continue
			}
			i++
			continue
		}
		if inSingle || inDouble || inBacktick {
			buf.WriteByte(c)
			if c == '\\' && (inSingle || inDouble) && i+1 < n {
				i++
				buf.WriteByte(input[i])
				i++
				continue
			}
			if (inSingle && c == '\'') || (inDouble && c == '"') || (inBacktick && c == '`') {
				// doubled quote stays inside the literal
				if i+1 < n && input[i+1] == c {
					i++
					buf.WriteByte(input[i])
				} else {
					inSingle = false
					inDouble = false
					inBacktick = false
				}
			}
			i++
			continue
		}
		if c == '-' && i+1 < n && input[i+1] == '-' {
			inLineCmt = true
			i += 2
			continue
		}
		if c == '/' && i+1 < n && input[i+1] == '*' {
			inBlockCmt = true
			i += 2
			continue
		}
		switch c {
		case '\'':
			inSingle = true
			buf.WriteByte(c)
		case '"':
			inDouble = true
			buf.WriteByte(c)
		case '`':
			inBacktick = true
			buf.WriteByte(c)
		case ';':
			flush()
		default:
			buf.WriteByte(c)
		}
		i++
	}
	flush()
	return stmts
}
