package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
)

// PostgreSQL stores both settings as signed integer milliseconds.
const maxTimeout = math.MaxInt32 * time.Millisecond

func validateTimeout(name string, d time.Duration) error {
	if d < 0 || d > maxTimeout || d%time.Millisecond != 0 {
		return fmt.Errorf("%s must be whole milliseconds between zero and %s, got %s", name, maxTimeout, d)
	}
	return nil
}

// RunTransaction binds the SQL and table helpers to the connection that owns the limits.
func (db *DB) RunTransaction(ctx context.Context, lock, statement time.Duration, fn func(sqlconnect.Tx) error) error {
	if err := validateTimeout("lock_timeout", lock); err != nil {
		return err
	}
	if err := validateTimeout("statement_timeout", statement); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if lock != 0 || statement != 0 {
		// pg_settings exposes both values in milliseconds. Zero disables a limit.
		// Only shorten an existing bound, and restore it on commit or rollback.
		_, err = tx.ExecContext(ctx, `
            SELECT pg_catalog.set_config(name, requested.ms::text, true)
            FROM pg_catalog.pg_settings
            JOIN (VALUES ('lock_timeout', $1::int), ('statement_timeout', $2::int))
                AS requested(name, ms) USING (name)
            WHERE requested.ms > 0
              AND CASE WHEN name IN ('lock_timeout', 'statement_timeout')
                       THEN setting::int = 0 OR requested.ms < setting::int END`, lock.Milliseconds(), statement.Milliseconds())
		if err != nil {
			return fmt.Errorf("applying transaction timeouts: %w", err)
		}
	}
	if err = fn(db.BindTx(tx)); err != nil {
		return err
	}
	// database/sql may already have rolled back a canceled transaction.
	if err = tx.Commit(); errors.Is(err, sql.ErrTxDone) && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
