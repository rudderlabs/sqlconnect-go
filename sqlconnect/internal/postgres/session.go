package postgres

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/lib/pq"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

// Give a healthy server time to acknowledge pq's normal cancel request.
// The extra deadline bounds a lost response, including BEGIN and COMMIT.
const cancelGrace = time.Second

type (
	transactionKey struct{}
	socketKey      struct{}
)

type sessionConnector struct {
	*pq.Connector
	util.GuardedDialer
}

func (c *sessionConnector) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	socket, err := c.GuardedDialer.DialContext(ctx, network, address)
	// pq sends cancel requests on a separate connection, without this key.
	if capture, ok := ctx.Value(socketKey{}).(func(net.Conn)); ok && err == nil {
		capture(socket)
	}
	return socket, err
}

func (c *sessionConnector) Connect(ctx context.Context) (driver.Conn, error) {
	var socket net.Conn
	var stop func() bool
	capture := func(conn net.Conn) {
		if stop != nil { // A second dial replaces an unsuccessful SSL negotiation.
			stop()
			_ = socket.Close()
		}
		socket = conn
		// The dial context ends when TCP connects. Only the parent spans startup.
		stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
	}
	conn, err := c.Connector.Connect(context.WithValue(ctx, socketKey{}, capture))
	if stop != nil && !stop() && err == nil {
		err = ctx.Err()
	}
	if err != nil {
		// pq can leave the first socket open if a fallback dial fails.
		if socket != nil {
			_ = socket.Close()
		}
		return nil, interruptedIO(ctx, err)
	}
	raw, ok := conn.(pqConn)
	if !ok || socket == nil {
		_ = conn.Close()
		return nil, errors.New("postgres: unsupported pq connection")
	}
	return &session{pqConn: raw, socket: socket}, nil
}

// Keep both causes when cancellation interrupts a socket. A server rejection
// or application error can race with cancellation and must stand on its own.
func interruptedIO(ctx context.Context, err error) error {
	if cause := ctx.Err(); cause != nil && (errors.Is(err, net.ErrClosed) || errors.Is(err, os.ErrDeadlineExceeded)) {
		return fmt.Errorf("%w: %w", err, cause)
	}
	return err
}

// Keep the interfaces database/sql uses for arguments, context-aware
// operations, validation and reuse of a pooled pq connection.
type pqConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.NamedValueChecker
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

type session struct {
	pqConn
	socket      net.Conn
	interrupted bool
}

func (s *session) IsValid() bool { return !s.interrupted && s.pqConn.IsValid() }

func (s *session) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if ctx.Value(transactionKey{}) == nil {
		return s.pqConn.BeginTx(ctx, opts)
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		if err := s.socket.SetDeadline(time.Now().Add(cancelGrace)); err != nil {
			_ = s.socket.Close()
		}
	})
	finish := func() {
		if !stop() {
			<-done
			s.interrupted = true
		}
	}
	tx, err := s.pqConn.BeginTx(ctx, opts)
	if err != nil {
		finish()
		return nil, interruptedIO(ctx, err)
	}
	return &sessionTx{tx, finish}, nil
}

// Disarm the deadline before database/sql can lend this socket to another caller.
type sessionTx struct {
	driver.Tx
	finish func()
}

func (tx *sessionTx) Commit() error {
	defer tx.finish()
	return tx.Tx.Commit()
}

func (tx *sessionTx) Rollback() error {
	defer tx.finish()
	return tx.Tx.Rollback()
}
