package clickhouse

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"net"
	"strconv"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/clickhousequery"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/base"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/cherr"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/chpolicy"
)

// Pool limits, set on the *sql.DB.
const (
	maxOpenConns    = 10
	maxIdleConns    = 5
	connMaxLifetime = 30 * time.Minute
	// dialTimeout bounds the lookup and the TCP dial of one connection.
	dialTimeout = 90 * time.Second
	// controlConns is the size of the control pool. StopQuery uses it, so a
	// stop never waits for a slot in the main pool.
	controlConns = 2
)

// DB is the ClickHouse client.
type DB struct {
	*base.DB
	cfg  Config
	env  openEnv
	opts *ch.Options
	// validateSem bounds concurrent ValidateContext calls.
	validateSem chan struct{}
	// connector opens connections outside the pool, for the validation
	// lookup of a refused hello setting.
	connector *connectGuard
	// control is the pool of StopQuery. A run can hold every main pool
	// connection, and a stop must still reach the server.
	control *sql.DB
}

// openEnv is what NewDB takes from the process. Tests replace it.
type openEnv struct {
	policy        chpolicy.Policy
	dynamicPolicy bool
	resolver      resolver
	// rootCAs is test-only; production passes nil and uses the system roots.
	rootCAs                  *x509.CertPool
	dialTimeout, readTimeout time.Duration
}

func productionEnv() openEnv {
	p, _ := chpolicy.Current()
	return openEnv{
		policy: p, dynamicPolicy: true, resolver: net.DefaultResolver,
		dialTimeout: dialTimeout, readTimeout: clickhousequery.MaxRunBudget + 60*time.Second,
	}
}

// NewDB parses the account config and opens a lazy pool. It sends no request.
// Without an explicit dial policy, the fixed refused address set still applies.
func NewDB(configJSON json.RawMessage) (*DB, error) { return newDB(configJSON, productionEnv()) }

func newDB(configJSON json.RawMessage, env openEnv) (*DB, error) {
	cfg, err := parseConfig(configJSON, env.policy.AllowPlainHTTP)
	if err != nil {
		return nil, err
	}
	var tlsConfig *tls.Config
	if *cfg.Secure {
		// ServerName stays empty: net/http takes it from Options.Addr, which
		// keeps the configured hostname while the dialer dials the checked IP.
		tlsConfig = &tls.Config{RootCAs: env.rootCAs, MinVersion: tls.VersionTLS12}
	}
	dialer := newGuardedDialer(cfg.Host, env.policy, env.resolver, env.dialTimeout)
	dialer.dynamicPolicy = env.dynamicPolicy
	opts := &ch.Options{
		Protocol:         ch.HTTP,
		Addr:             []string{net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.PortOrDefault()))},
		Auth:             ch.Auth{Database: cfg.Database, Username: cfg.User, Password: cfg.Password},
		TLS:              tlsConfig,
		DialContext:      dialer.DialContext,
		DialTimeout:      env.dialTimeout,
		ReadTimeout:      env.readTimeout,
		MaxOpenConns:     maxOpenConns,
		MaxIdleConns:     maxIdleConns,
		ConnMaxLifetime:  connMaxLifetime,
		ConnOpenStrategy: ch.ConnOpenInOrder,
		Compression:      &ch.Compression{Method: ch.CompressionLZ4},
		TransportFunc:    newTransportFunc(),
	}
	connector := &connectGuard{next: ch.Connector(opts)}
	sqldb := sql.OpenDB(connector)
	sqldb.SetMaxOpenConns(maxOpenConns)
	sqldb.SetMaxIdleConns(maxIdleConns)
	sqldb.SetConnMaxLifetime(connMaxLifetime)
	control := sql.OpenDB(connector)
	control.SetMaxOpenConns(controlConns)
	control.SetMaxIdleConns(1)
	control.SetConnMaxLifetime(connMaxLifetime)
	d := &DB{cfg: cfg, env: env, opts: opts, validateSem: make(chan struct{}, maxConcurrentValidations), connector: connector, control: control}
	d.DB = base.NewDB(sqldb, control.Close,
		base.WithDialect(newDialect()),
		base.WithColumnTypeMapper(func(c base.ColumnType) string { return canonicalType(c.DatabaseTypeName()) }),
	)
	return d, nil
}

// connectGuard opens every pool connection. clickhouse-go sends a hello query when
// it opens a connection; the guard gives that query the hello map and a fresh
// query id, never the caller's statement map, and bounds any error.
type connectGuard struct{ next driver.Connector }

func (g *connectGuard) Connect(parent context.Context) (driver.Conn, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if dl, ok := parent.Deadline(); ok {
		var cancelDeadline context.CancelFunc
		ctx, cancelDeadline = context.WithDeadline(ctx, dl)
		defer cancelDeadline()
	}
	// The caller's cancellation still ends the dial and the hello.
	stop := context.AfterFunc(parent, cancel)
	defer stop()
	hello := helloSettings()
	if m, ok := parent.Value(helloOverrideKey{}).(map[string]any); ok {
		hello = m
	}
	// clickhouse-go strips per-query context options from its HTTP handshake, so
	// guardedTransport applies the hello settings and query id from helloRequestKey.
	ctx = context.WithValue(ctx, helloRequestKey{}, helloRequest{
		settings: hello,
		queryID:  clickhousequery.NewQueryID(),
	})
	conn, err := g.next.Connect(ctx)
	if err != nil {
		return nil, bound("connect", "", err)
	}
	return &guardConn{inner: conn}, nil
}

// helloOverrideKey replaces the hello map of one connection open. Only the
// validation lookup of a refused hello setting sets it.
type helloOverrideKey struct{}

// helloRequestKey passes the connection-open hello settings and query id to
// guardedTransport so clickhouse-go's handshake option stripping does not drop them.
type helloRequestKey struct{}

type helloRequest struct {
	settings map[string]any
	queryID  string
}

func (g *connectGuard) Driver() driver.Driver { return g.next.Driver() }

// ClassifyError implements sqlconnect.ErrorClassifier.
func (db *DB) ClassifyError(err error) sqlconnect.ErrorInfo { return classify(err) }

// Begin is not supported: ClickHouse has no transactions on this path.
func (db *DB) Begin() (*sql.Tx, error) { return nil, txUnsupported() }

// BeginTx is not supported: ClickHouse has no transactions on this path.
func (db *DB) BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error) {
	return nil, txUnsupported()
}

// Prepare is not supported: the driver sends every statement once.
func (db *DB) Prepare(string) (*sql.Stmt, error) { return nil, prepUnsupported() }

// PrepareContext is not supported: the driver sends every statement once.
func (db *DB) PrepareContext(context.Context, string) (*sql.Stmt, error) {
	return nil, prepUnsupported()
}

func txUnsupported() error {
	return wrap(cherr.CodeTransactionsUnsupported, "", fixedMessages[cherr.CodeTransactionsUnsupported], sqlconnect.ErrNotSupported)
}

func prepUnsupported() error {
	return wrap(cherr.CodePrepareUnsupported, "", fixedMessages[cherr.CodePrepareUnsupported], sqlconnect.ErrNotSupported)
}

func init() {
	sqlconnect.RegisterDBFactory(DatabaseType, func(credentialsJSON json.RawMessage) (sqlconnect.DB, error) {
		return NewDB(credentialsJSON)
	})
}
