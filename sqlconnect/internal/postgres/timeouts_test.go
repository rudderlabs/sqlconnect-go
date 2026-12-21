package postgres_test

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"

	pgresource "github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/postgres"
)

func TestPostgresTimeouts(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pg, err := pgresource.Setup(pool, t)
	require.NoError(t, err)
	port, err := strconv.Atoi(pg.Port)
	require.NoError(t, err)
	config, err := json.Marshal(postgres.Config{Host: pg.Host, Port: port, DBName: pg.Database, User: pg.User, Password: pg.Password, SkipHostValidation: true})
	require.NoError(t, err)
	t.Run("default and zero timeout preserve raw pq connections", func(t *testing.T) {
		for _, opts := range [][]sqlconnect.DBOption{nil, {sqlconnect.WithConnectTimeout(0)}} {
			plain, err := sqlconnect.NewDB(postgres.DatabaseType, config, opts...)
			require.NoError(t, err)
			defer plain.Close()
			conn, err := plain.Conn(t.Context())
			require.NoError(t, err)
			require.NoError(t, conn.Raw(func(raw any) error {
				// NoticeHandler accepts only a native pq connection.
				require.Nil(t, pq.NoticeHandler(raw.(driver.Conn)))
				return nil
			}))
			require.NoError(t, conn.Close())
		}
	})
	db, err := sqlconnect.NewDB("postgres", config, sqlconnect.WithConnectTimeout(3*time.Second))
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err = db.ExecContext(ctx, "SET statement_timeout='5s'; SET lock_timeout=0")
	require.NoError(t, err)
	check := func(statement time.Duration, fn func(sqlconnect.Tx) error) error {
		return sqlconnect.InTransaction(ctx, db, fn, sqlconnect.WithStatementTimeout(statement), sqlconnect.WithLockTimeout(100*time.Millisecond))
	}
	require.NoError(t, check(2*time.Hour, func(tx sqlconnect.Tx) error {
		var st, lt string
		err := tx.QueryRowContext(ctx, "SELECT current_setting('statement_timeout'),current_setting('lock_timeout')").Scan(&st, &lt)
		require.NoError(t, err)
		require.Equal(t, "5s", st)
		require.Equal(t, "100ms", lt)
		_, err = tx.ExecContext(ctx, "CREATE TABLE unload(id int)")
		return err
	}))
	require.NoError(t, sqlconnect.InTransaction(ctx, db, func(tx sqlconnect.Tx) error {
		var st, lt string
		err := tx.QueryRowContext(ctx, "SELECT current_setting('statement_timeout'),current_setting('lock_timeout')").Scan(&st, &lt)
		require.NoError(t, err)
		require.Equal(t, "5s", st)
		require.Equal(t, "1s", lt)
		cols, err := tx.ListColumns(ctx, sqlconnect.NewRelationRef("unload", sqlconnect.WithSchema("public")))
		require.NoError(t, err)
		require.Len(t, cols, 1)
		return nil
	}, sqlconnect.WithLockTimeout(time.Second)))
	lock, err := pg.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = lock.Rollback() }()
	_, err = lock.ExecContext(ctx, "LOCK TABLE unload IN ACCESS SHARE MODE")
	require.NoError(t, err)
	ref := sqlconnect.NewRelationRef("unload", sqlconnect.WithSchema("public"))
	drop := func(tx sqlconnect.Tx) error { return tx.DropTable(ctx, ref) }
	for range 2 {
		err = check(time.Second, drop)
		var e *pq.Error
		require.ErrorAs(t, err, &e)
		require.Equal(t, pqerror.LockNotAvailable, e.Code)
		var restored string
		require.NoError(t, db.QueryRowContext(ctx, "SHOW lock_timeout").Scan(&restored))
		require.Equal(t, "0", restored)
	}
	err = check(200*time.Millisecond, func(tx sqlconnect.Tx) error {
		_, err := tx.ExecContext(ctx, "CREATE TABLE slow AS SELECT 1 AS id FROM pg_sleep(2)")
		return err
	})
	var e *pq.Error
	require.ErrorAs(t, err, &e)
	require.Equal(t, pqerror.QueryCanceled, e.Code)
	require.NoError(t, lock.Rollback())
	require.NoError(t, check(time.Second, drop))
	var st, lt string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT current_setting('statement_timeout'),current_setting('lock_timeout')").Scan(&st, &lt))
	require.Equal(t, "5s", st)
	require.Equal(t, "0", lt)
	require.NoError(t, ctx.Err())
	t.Run("server reports an uncertain outcome at commit", func(t *testing.T) {
		_, err := db.ExecContext(ctx, `
			CREATE TEMP TABLE outcomes(code text);
			CREATE FUNCTION pg_temp.report_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
			  RAISE EXCEPTION USING ERRCODE = NEW.code;
			END $$;
			CREATE CONSTRAINT TRIGGER report_outcome AFTER INSERT ON outcomes
			  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION pg_temp.report_outcome()`)
		require.NoError(t, err)
		for _, code := range []pqerror.Code{pqerror.TransactionResolutionUnknown, pqerror.TRStatementCompletionUnknown} {
			t.Run(string(code), func(t *testing.T) {
				err := sqlconnect.InTransaction(ctx, db, func(tx sqlconnect.Tx) error {
					_, err := tx.ExecContext(ctx, "INSERT INTO outcomes VALUES ($1)", code)
					return err
				})
				e, ok := errors.AsType[*pq.Error](err)
				require.True(t, ok, "%v", err)
				require.Equal(t, code, e.Code)
				require.ErrorIs(t, err, sqlconnect.ErrCommitUnknown)
			})
		}
	})
	t.Run("callback cannot escape to the pool", func(t *testing.T) {
		require.NoError(t, check(time.Second, func(tx sqlconnect.Tx) error {
			_, poolVisible := tx.(sqlconnect.DB)
			require.False(t, poolVisible)
			return nil
		}))
	})
	t.Run("cancellation before commit", func(t *testing.T) {
		parent, stop := context.WithCancel(ctx)
		defer stop()
		err := sqlconnect.InTransaction(parent, db, func(sqlconnect.Tx) error {
			stop()
			require.Eventually(t, func() bool { return db.Stats().InUse == 0 }, time.Second, time.Millisecond)
			return nil
		})
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestTimeoutValidation(t *testing.T) {
	var missing *postgres.DB
	require.ErrorIs(t, sqlconnect.InTransaction(t.Context(), missing, func(sqlconnect.Tx) error { return nil }), sqlconnect.ErrNotSupported)
	for _, d := range []time.Duration{-time.Second, time.Millisecond} {
		_, err := sqlconnect.NewDB("postgres", nil, sqlconnect.WithConnectTimeout(d))
		require.ErrorContains(t, err, "connect timeout")
	}
	db, err := sqlconnect.NewDB("postgres", []byte(`{"host":"127.0.0.1","skipHostValidation":true}`))
	require.NoError(t, err)
	defer db.Close()
	neverRun := func(sqlconnect.Tx) error {
		t.Fatal("invalid transaction reached the callback")
		return nil
	}
	require.ErrorContains(t, sqlconnect.InTransaction(t.Context(), db, nil), "nil transaction callback")
	require.ErrorContains(t, sqlconnect.InTransaction(t.Context(), db, neverRun, nil), "nil transaction option")
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, sqlconnect.InTransaction(canceled, db, neverRun), context.Canceled)
	for _, opt := range []sqlconnect.TxOption{sqlconnect.WithLockTimeout(-time.Second), sqlconnect.WithStatementTimeout(time.Microsecond), sqlconnect.WithLockTimeout((math.MaxInt32 + 1) * time.Millisecond)} {
		err = sqlconnect.InTransaction(t.Context(), db, neverRun, opt)
		require.ErrorContains(t, err, "timeout")
	}
}
