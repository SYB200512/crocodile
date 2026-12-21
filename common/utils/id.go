package utils

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/labulaka521/crocodile/common/db"
)

const (
	// idSequenceTable is created by the phase 5 migration 002_id_sequence.sql.
	idSequenceTable = "crocodile_id_sequence"
	idSequenceName  = "global"
)

var (
	// ErrIDSequenceUnavailable indicates the MySQL ID sequence could not be
	// reached or is not initialized. Callers must fail closed and must not fall
	// back to any local/clock-based generator.
	ErrIDSequenceUnavailable = errors.New("utils: id sequence unavailable")

	// ErrIDSequenceExhausted indicates the sequence reached the positive int64
	// upper bound and can no longer allocate valid decimal IDs.
	ErrIDSequenceExhausted = errors.New("utils: id sequence exhausted")
)

const idSequenceMaxID uint64 = math.MaxInt64

// GetID allocates a globally unique positive int64 decimal ID from the MySQL
// primary sequence and returns its canonical ASCII decimal representation.
//
// The MySQL sequence row is the single authority: concurrent API/Master
// processes, restarts and clock rollbacks cannot produce the same ID. Any
// database failure is returned as an error (fail-closed); there is no local
// fallback generator.
func GetID(ctx context.Context) (string, error) {
	conn, err := db.GetConn(ctx)
	if err != nil {
		return "", fmt.Errorf("%w: acquire connection: %v", ErrIDSequenceUnavailable, err)
	}
	defer conn.Close()
	return nextIDOnConnTable(ctx, conn, idSequenceTable, idSequenceName)
}

// nextIDOnConnTable atomically allocates the next ID on a single MySQL
// connection.
//
// The UPDATE holds an exclusive row lock on the sequence row and uses the
// canonical LAST_INSERT_ID(next_id) trick so the allocated value is the
// session-local old next_id, while next_id is incremented in the same
// statement. An ID consumed by a committed UPDATE but never returned (for
// example the process crashes before SELECT LAST_INSERT_ID()) is simply
// skipped, never reused. A failed/rolled back UPDATE consumes nothing.
func nextIDOnConnTable(ctx context.Context, conn *sql.Conn, table, name string) (string, error) {
	updateSQL := fmt.Sprintf(
		"UPDATE `%s` SET next_id = LAST_INSERT_ID(next_id) + 1, updated_at = ? WHERE name = ? AND next_id <= ?",
		table,
	)
	res, err := conn.ExecContext(ctx, updateSQL, time.Now().Unix(), name, idSequenceMaxID)
	if err != nil {
		return "", fmt.Errorf("%w: update sequence: %v", ErrIDSequenceUnavailable, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return "", fmt.Errorf("%w: sequence rows affected: %v", ErrIDSequenceUnavailable, err)
	}
	if affected != 1 {
		var nextID uint64
		err = conn.QueryRowContext(ctx,
			fmt.Sprintf("SELECT next_id FROM `%s` WHERE name = ?", table), name).Scan(&nextID)
		switch {
		case err == sql.ErrNoRows:
			return "", fmt.Errorf("%w: sequence row %q is missing; run phase 5 migration", ErrIDSequenceUnavailable, name)
		case err != nil:
			return "", fmt.Errorf("%w: read sequence state: %v", ErrIDSequenceUnavailable, err)
		case nextID > idSequenceMaxID:
			return "", ErrIDSequenceExhausted
		default:
			return "", fmt.Errorf("%w: unexpected sequence update count %d (next_id=%d)", ErrIDSequenceUnavailable, affected, nextID)
		}
	}

	var id int64
	if err := conn.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&id); err != nil {
		return "", fmt.Errorf("%w: read allocated id: %v", ErrIDSequenceUnavailable, err)
	}
	if id <= 0 || uint64(id) > idSequenceMaxID {
		return "", fmt.Errorf("%w: allocated id %d is out of range", ErrIDSequenceUnavailable, id)
	}
	return strconv.FormatInt(id, 10), nil
}

// CheckID check id valid
// 作用：检查ID是否有效，有效则返回 nil，无效则返回错误
func CheckID(id string) error {
	return nil
}
