package sqlconnect

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// ErrCommitUnknown means the server may have committed the changes. Check
// their effects before repeating a transaction that is not idempotent.
var ErrCommitUnknown = errors.New("commit outcome unknown")

// Tx runs SQL and table operations on the same transaction. Consume all rows
// before returning from the callback. InTransaction owns commit and rollback.
type Tx interface {
	DropTable(context.Context, RelationRef) error
	TableExists(context.Context, RelationRef) (bool, error)
	ListColumns(context.Context, RelationRef) ([]ColumnRef, error)
	CountTableRows(context.Context, RelationRef) (int, error)
	GetRowCountForQuery(context.Context, string, ...any) (int, error)
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type txOptions struct {
	lock, statement time.Duration
}

// TxOption configures one transaction. Repeating an option replaces only that limit.
type TxOption func(*txOptions)

// WithLockTimeout caps each lock wait. Zero leaves the server setting alone.
func WithLockTimeout(d time.Duration) TxOption { return func(o *txOptions) { o.lock = d } }

// WithStatementTimeout caps each statement. Zero leaves the server setting alone.
func WithStatementTimeout(d time.Duration) TxOption { return func(o *txOptions) { o.statement = d } }

// InTransaction runs fn at most once on a Postgres transaction with local limits.
// To bound reads from an unresponsive peer, give ctx a deadline and open
// the pool with a positive WithConnectTimeout. Check for ErrCommitUnknown
// before deciding whether it is safe to repeat the work.
func InTransaction(ctx context.Context, db DB, fn func(Tx) error, opts ...TxOption) error {
	runner, ok := db.(interface {
		RunTransaction(context.Context, time.Duration, time.Duration, func(Tx) error) error
	})
	if !ok || isNil(runner) {
		return fmt.Errorf("transaction limits: %w", ErrNotSupported)
	}
	if fn == nil {
		return errors.New("nil transaction callback")
	}
	var o txOptions
	for _, opt := range opts {
		if opt == nil {
			return errors.New("nil transaction option")
		}
		opt(&o)
	}
	return runner.RunTransaction(ctx, o.lock, o.statement, fn)
}
