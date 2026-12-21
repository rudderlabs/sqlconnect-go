package postgres_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"

	pgresource "github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/base"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/postgres"
)

type rejectedStartup struct {
	cancel context.CancelFunc
	err    error
}

func (c rejectedStartup) Driver() driver.Driver { return &pq.Driver{} }

func (c rejectedStartup) Connect(context.Context) (driver.Conn, error) {
	c.cancel()
	return nil, c.err
}

func TestPostgresStartupRejection(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rejected := &pq.Error{Code: pqerror.InvalidPassword, Severity: pqerror.SeverityFatal}
	pool := sql.OpenDB(rejectedStartup{cancel, rejected})
	defer pool.Close()
	db := &postgres.DB{DB: &base.DB{DB: pool}}
	err := sqlconnect.InTransaction(ctx, db, func(sqlconnect.Tx) error {
		t.Fatal("unexpected callback on failed startup")
		return nil
	})
	require.ErrorIs(t, err, rejected)
}

// Hold exactly one reply on the first connection. Cancel requests and new
// connections still reach Postgres normally.
type delayedReply struct {
	io.Writer
	hold    atomic.Bool
	waiting chan struct{}
	release chan struct{}
	client  chan net.Conn
}

func (r *delayedReply) Write(p []byte) (int, error) {
	if r.hold.CompareAndSwap(true, false) {
		close(r.waiting)
		select {
		case <-r.release:
		case <-time.After(10 * time.Second):
			return 0, context.DeadlineExceeded
		}
	}
	return r.Writer.Write(p)
}

func (r *delayedReply) disconnect(t *testing.T) {
	t.Helper()
	select {
	case conn := <-r.client:
		require.NoError(t, conn.Close())
	case <-time.After(time.Second):
		t.Fatal("no client connection to close")
	}
}

func delayPostgresReply(t *testing.T, pg *pgresource.Resource) (sqlconnect.DB, *delayedReply) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	reply := &delayedReply{waiting: make(chan struct{}), release: make(chan struct{}, 1), client: make(chan net.Conn, 1)}
	var handlers sync.WaitGroup
	t.Cleanup(func() {
		close(reply.release)
		_ = listener.Close()
		handlers.Wait()
	})
	handlers.Go(func() {
		for first := true; ; first = false {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			handlers.Go(func() {
				defer client.Close()
				server, err := net.DialTimeout("tcp", net.JoinHostPort(pg.Host, pg.Port), 5*time.Second)
				if err != nil {
					return
				}
				defer server.Close()
				until := time.Now().Add(15 * time.Second)
				_ = server.SetDeadline(until)
				_ = client.SetDeadline(until)
				handlers.Go(func() { _, _ = io.Copy(server, client); _ = server.Close() })
				if first {
					reply.client <- client
					reply.Writer = client
					_, _ = io.Copy(reply, server)
				} else {
					_, _ = io.Copy(client, server)
				}
			})
		}
	})
	raw, err := json.Marshal(postgres.Config{
		Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port, DBName: pg.Database,
		User: pg.User, Password: pg.Password, SkipHostValidation: true,
	})
	require.NoError(t, err)
	db, err := sqlconnect.NewDB(postgres.DatabaseType, raw, sqlconnect.WithConnectTimeout(time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	return db, reply
}

func TestPostgresStartupCleanup(t *testing.T) {
	for _, mode := range []pq.SSLMode{pq.SSLModeDisable, pq.SSLModeRequire, pq.SSLModePrefer} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			const startupLimit = 10 * time.Second
			end := time.Now().Add(startupLimit)
			listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			defer listener.Close()
			require.NoError(t, listener.SetDeadline(end))
			raw, err := json.Marshal(postgres.Config{
				Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port,
				User: rand.Text(), DBName: rand.Text(), SSLMode: string(mode), SkipHostValidation: true,
			})
			require.NoError(t, err)
			db, err := sqlconnect.NewDB(postgres.DatabaseType, raw, sqlconnect.WithConnectTimeout(startupLimit))
			require.NoError(t, err)
			defer db.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				result <- sqlconnect.InTransaction(ctx, db, func(sqlconnect.Tx) error {
					return errors.New("unexpected callback during startup")
				})
			}()
			conn, err := listener.Accept()
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.SetDeadline(end))
			if mode == pq.SSLModePrefer {
				// Reject SSL and refuse the fallback TCP connection.
				require.NoError(t, listener.Close())
				var sslRequest struct{ Length, Code uint32 }
				require.NoError(t, binary.Read(conn, binary.BigEndian, &sslRequest))
				_, err = conn.Write([]byte{'N'})
				require.NoError(t, err)
			} else {
				_, err = io.ReadFull(conn, make([]byte, 1))
				require.NoError(t, err)
				cancel()
			}
			select {
			case err := <-result:
				if mode == pq.SSLModePrefer {
					require.ErrorIs(t, err, syscall.ECONNREFUSED)
				} else {
					require.ErrorIs(t, err, context.Canceled)
				}
			case <-time.After(time.Second):
				t.Fatal("startup did not return")
			}
			require.Zero(t, db.Stats().InUse)
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(time.Second)))
			_, err = io.Copy(io.Discard, conn)
			require.NoError(t, err, "the peer should see the socket close")
		})
	}
}

func TestPostgresInterruptedResponse(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pg, err := pgresource.Setup(pool, t)
	require.NoError(t, err)
	_, err = pg.DB.ExecContext(t.Context(), "CREATE TABLE writes(id text UNIQUE DEFERRABLE INITIALLY DEFERRED)")
	require.NoError(t, err)
	t.Run("replace a stale idle connection before invoking the callback", func(t *testing.T) {
		db, reply := delayPostgresReply(t, pg)
		ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		var before, after int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&before))
		reply.disconnect(t)
		var calls int
		err := sqlconnect.InTransaction(ctx, db, func(tx sqlconnect.Tx) error {
			calls++
			return tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&after)
		})
		require.NoError(t, err)
		require.Equal(t, 1, calls)
		require.NotEqual(t, before, after)
	})
	for _, phase := range []string{"lost commit", "canceled begin", "rejected commit"} {
		t.Run(phase, func(t *testing.T) {
			db, reply := delayPostgresReply(t, pg)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.NoError(t, db.PingContext(ctx))
			id := rand.Text()
			var calls int
			reply.hold.Store(phase == "canceled begin")
			result := make(chan error, 1)
			go func() {
				result <- sqlconnect.InTransaction(ctx, db, func(tx sqlconnect.Tx) error {
					calls++
					if _, err := tx.ExecContext(ctx, "INSERT INTO writes VALUES ($1)", id); err != nil {
						return err
					}
					if phase == "rejected commit" {
						if _, err := tx.ExecContext(ctx, "INSERT INTO writes VALUES ($1)", id); err != nil {
							return err
						}
					}
					reply.hold.Store(true)
					return nil
				})
			}()
			select {
			case <-reply.waiting:
			case err := <-result:
				t.Fatalf("no response held: %v", err)
			case <-ctx.Done():
				t.Fatal("no reply from local Postgres")
			}
			if phase == "lost commit" {
				reply.disconnect(t)
			} else {
				cancel()
				reply.release <- struct{}{}
			}
			select {
			case err := <-result:
				switch phase {
				case "lost commit":
					require.NoError(t, ctx.Err())
					require.NotErrorIs(t, err, driver.ErrBadConn)
					require.ErrorIs(t, err, sqlconnect.ErrCommitUnknown)
					require.Equal(t, 1, calls)
					var count int
					require.NoError(t, pg.DB.QueryRowContext(ctx, "SELECT count(*) FROM writes WHERE id=$1", id).Scan(&count))
					require.Equal(t, 1, count)
				case "canceled begin":
					require.ErrorIs(t, err, context.Canceled)
					require.Zero(t, calls)
				case "rejected commit":
					e, ok := errors.AsType[*pq.Error](err)
					require.True(t, ok)
					require.Equal(t, pqerror.UniqueViolation, e.Code)
					require.NotErrorIs(t, err, sqlconnect.ErrCommitUnknown)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("held response prevented transaction cleanup")
			}
		})
	}
	for _, phase := range []string{"begin", "query", "commit", "rollback"} {
		t.Run(phase, func(t *testing.T) {
			id := rand.Text()
			abort := errors.New("callback stopped")
			db, reply := delayPostgresReply(t, pg)
			var before int
			require.NoError(t, db.QueryRowContext(t.Context(), "SELECT pg_backend_pid()").Scan(&before))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			reply.hold.Store(phase == "begin")
			go func() {
				result <- sqlconnect.InTransaction(ctx, db, func(tx sqlconnect.Tx) error {
					if _, err := tx.ExecContext(ctx, "INSERT INTO writes VALUES ($1)", id); err != nil {
						return err
					}
					reply.hold.Store(true)
					switch phase {
					case "query":
						_, err := tx.ExecContext(ctx, "SELECT 1")
						return err
					case "rollback":
						return abort
					default:
						return nil
					}
				}, sqlconnect.WithStatementTimeout(time.Second))
			}()
			select {
			case <-reply.waiting:
			case err := <-result:
				t.Fatalf("operation returned before the reply was held: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("no reply from local Postgres")
			}
			cancel()
			select {
			case err := <-result:
				require.Error(t, err)
				switch phase {
				case "commit":
					require.ErrorIs(t, err, sqlconnect.ErrCommitUnknown)
					require.NotErrorIs(t, err, driver.ErrBadConn)
				case "rollback":
					require.ErrorIs(t, err, abort)
				case "begin", "query":
					require.ErrorIs(t, err, context.Canceled)
					require.ErrorIs(t, err, os.ErrDeadlineExceeded)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("still holding %d connection(s) after cancel and the server limit", db.Stats().InUse)
			}
			fresh, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			var after int
			var visible bool
			require.NoError(t, db.QueryRowContext(fresh, "SELECT pg_backend_pid(), EXISTS(SELECT FROM writes WHERE id=$1)", id).Scan(&after, &visible))
			require.NotEqual(t, before, after)
			require.Equal(t, phase == "commit", visible)
		})
	}
	t.Run("previous context cannot interrupt the next borrower", func(t *testing.T) {
		db, _ := delayPostgresReply(t, pg)
		ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
		defer stop()
		var first int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&first))
		for range 50 {
			parent, cancel := context.WithCancel(ctx)
			err := sqlconnect.InTransaction(parent, db, func(tx sqlconnect.Tx) error {
				_, err := tx.ExecContext(parent, "SELECT 1")
				return err
			})
			require.NoError(t, err)
			require.NoError(t, sqlconnect.InTransaction(ctx, db, func(tx sqlconnect.Tx) error {
				cancel()
				var pid int
				require.NoError(t, tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid))
				require.Equal(t, first, pid)
				return nil
			}))
		}
		// A leaked cancellation deadline can outlive all of the fast queries.
		var after int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT pg_backend_pid() FROM pg_sleep(2)").Scan(&after))
		require.Equal(t, first, after)
	})
}
