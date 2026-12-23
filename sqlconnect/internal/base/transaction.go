package base

import (
	"context"
	"database/sql"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
)

// BindTx gives the table helpers a private executor without changing the pool
// used by concurrent callers. Only expose operations that honor the transaction.
func (db DB) BindTx(tx *sql.Tx) sqlconnect.Tx {
	db.tx = tx
	return struct{ sqlconnect.Tx }{&db}
}

func (db *DB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if db.tx != nil {
		return db.tx.ExecContext(ctx, query, args...)
	}
	return db.DB.ExecContext(ctx, query, args...)
}

func (db *DB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if db.tx != nil {
		return db.tx.QueryContext(ctx, query, args...)
	}
	return db.DB.QueryContext(ctx, query, args...)
}

func (db *DB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if db.tx != nil {
		return db.tx.QueryRowContext(ctx, query, args...)
	}
	return db.DB.QueryRowContext(ctx, query, args...)
}
