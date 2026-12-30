package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/labulaka521/crocodile/common/db"
)

func TestBatch4WritablePrimaryProbeRealMySQL(t *testing.T) {
	setupTestMySQL(t)
	ctx := context.Background()
	if err := ApplyPhase5Migration(ctx); err != nil {
		t.Fatalf("ApplyPhase5Migration() error = %v", err)
	}

	baseDSN := os.Getenv(testMySQLDSNEnv)
	baseCfg, err := mysql.ParseDSN(baseDSN)
	if err != nil {
		t.Fatalf("ParseDSN(%s) error = %v", baseDSN, err)
	}
	adminCfg := *baseCfg
	adminCfg.DBName = ""
	adminDB, err := sql.Open("mysql", adminCfg.FormatDSN())
	if err != nil {
		t.Fatalf("open admin db error = %v", err)
	}
	t.Cleanup(func() { _ = adminDB.Close() })
	if err := adminDB.PingContext(ctx); err != nil {
		t.Fatalf("admin ping error = %v", err)
	}
	schema := baseCfg.DBName
	if schema == "" {
		schema = "crocodile"
	}
	probeTable := "`" + schema + "`.`crocodile_internal_probe`"
	probeValue := func() (value, updatedAt int64) {
		t.Helper()
		if err := adminDB.QueryRowContext(ctx,
			"SELECT probe_value, updated_at FROM "+probeTable+" WHERE probe_id = ?", writeProbeID).
			Scan(&value, &updatedAt); err != nil {
			t.Fatalf("query probe row error = %v", err)
		}
		return value, updatedAt
	}
	beforeValue, beforeUpdated := probeValue()

	// 1) Normal writable primary: probe succeeds and rolls back without leaving
	// any persistent change.
	if err := CheckWritablePrimary(ctx); err != nil {
		t.Fatalf("CheckWritablePrimary() on writable primary error = %v", err)
	}
	afterValue, afterUpdated := probeValue()
	if afterValue != beforeValue || afterUpdated != beforeUpdated {
		t.Fatalf("write probe mutated persistent state: before=(%d,%d) after=(%d,%d)",
			beforeValue, beforeUpdated, afterValue, afterUpdated)
	}
	// All accept/finish transactions run as READ WRITE REPEATABLE READ on the
	// same pinned primary connection.
	if err := WithMasterTx(ctx, func(tx *sql.Tx) error {
		var readOnly int
		if err := tx.QueryRowContext(ctx, "SELECT @@transaction_read_only").Scan(&readOnly); err != nil {
			return err
		}
		if readOnly != 0 {
			return fmt.Errorf("transaction_read_only=%d, want 0", readOnly)
		}
		return nil
	}); err != nil {
		t.Fatalf("WithMasterTx() read-write verification error = %v", err)
	}

	// 2) @@read_only=0 but actual writes fail: SELECT-only MySQL account.
	// The write probe must fail-closed and leave the probe row untouched.
	const roUser = "croc_p4_write_probe_ro"
	const roPass = "croc_p4_write_probe_ro_pw"
	if _, err := adminDB.ExecContext(ctx, "DROP USER IF EXISTS '"+roUser+"'@'%'"); err != nil {
		t.Fatalf("drop old restricted user error = %v", err)
	}
	if _, err := adminDB.ExecContext(ctx,
		"CREATE USER '"+roUser+"'@'%' IDENTIFIED BY '"+roPass+"'"); err != nil {
		t.Fatalf("create restricted user error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminDB.ExecContext(context.Background(), "DROP USER IF EXISTS '"+roUser+"'@'%'")
	})
	if _, err := adminDB.ExecContext(ctx,
		"GRANT SELECT ON `"+schema+"`.* TO '"+roUser+"'@'%'"); err != nil {
		t.Fatalf("grant restricted user error = %v", err)
	}
	roCfg := *baseCfg
	roCfg.User = roUser
	roCfg.Passwd = roPass
	roDSN := roCfg.FormatDSN()
	roDB, err := sql.Open("mysql", roDSN)
	if err != nil {
		t.Fatalf("open restricted db error = %v", err)
	}
	var readOnly, superReadOnly int
	if err := roDB.QueryRowContext(ctx, "SELECT @@read_only, @@super_read_only").Scan(&readOnly, &superReadOnly); err != nil {
		_ = roDB.Close()
		t.Fatalf("restricted connection read_only query error = %v", err)
	}
	if readOnly != 0 {
		_ = roDB.Close()
		t.Fatalf("test precondition failed: @@read_only=%d, want 0", readOnly)
	}
	_, _ = roDB.ExecContext(ctx, "SELECT 1")
	_ = roDB.Close()

	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(roDSN),
		db.MaxIdleConnection(1),
		db.MaxOpenConnection(2),
	); err != nil {
		t.Logf("db.NewDb(restricted user) ping returned %v (probe still must fail closed)", err)
	}
	t.Cleanup(func() {
		_ = db.NewDb(
			db.Drivename("mysql"),
			db.Dsn(baseDSN),
			db.MaxIdleConnection(4),
			db.MaxOpenConnection(10),
		)
	})
	probeErr := CheckWritablePrimary(ctx)
	if probeErr == nil {
		t.Fatal("CheckWritablePrimary(read_only=0 but UPDATE denied) error = nil, want fail-closed")
	}
	if !errors.Is(probeErr, ErrExecutionStoreUnavailable) {
		t.Fatalf("write-probe failure error = %v, want wrapped ErrExecutionStoreUnavailable", probeErr)
	}
	if errors.Is(probeErr, ErrNotWritablePrimary) {
		t.Fatalf("write-probe failure was misclassified as read_only: %v", probeErr)
	}
	gotValue, gotUpdated := probeValue()
	if gotValue != beforeValue || gotUpdated != beforeUpdated {
		t.Fatalf("failed probe mutated probe row: before=(%d,%d) after=(%d,%d)",
			beforeValue, beforeUpdated, gotValue, gotUpdated)
	}

	// Restore the normal authority pool before checking the probe row guard.
	if err := db.NewDb(
		db.Drivename("mysql"),
		db.Dsn(baseDSN),
		db.MaxIdleConnection(4),
		db.MaxOpenConnection(10),
	); err != nil {
		t.Fatalf("restore db.NewDb() error = %v", err)
	}

	// 3) Missing internal probe row also fails closed.
	if _, err := adminDB.ExecContext(ctx,
		"DELETE FROM "+probeTable+" WHERE probe_id = ?", writeProbeID); err != nil {
		t.Fatalf("delete probe row error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = adminDB.ExecContext(context.Background(),
			"INSERT INTO "+probeTable+" (probe_id, probe_value, updated_at) VALUES (?, ?, ?) "+
				"ON DUPLICATE KEY UPDATE probe_id = probe_id", writeProbeID, 1, 0)
	})
	missingErr := CheckWritablePrimary(ctx)
	if missingErr == nil || !errors.Is(missingErr, ErrExecutionStoreUnavailable) {
		t.Fatalf("CheckWritablePrimary(missing probe row) = %v, want ErrExecutionStoreUnavailable", missingErr)
	}
	if _, err := adminDB.ExecContext(ctx,
		"INSERT INTO "+probeTable+" (probe_id, probe_value, updated_at) VALUES (?, ?, ?)",
		writeProbeID, beforeValue, beforeUpdated); err != nil {
		t.Fatalf("restore probe row error = %v", err)
	}
	if err := CheckWritablePrimary(ctx); err != nil {
		t.Fatalf("CheckWritablePrimary(after restore) error = %v", err)
	}
}
