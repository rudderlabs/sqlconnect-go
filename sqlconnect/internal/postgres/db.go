package postgres

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"time"

	"github.com/lib/pq" // postgres driver

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/base"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/sshtunnel"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

const (
	DatabaseType = "postgres"
)

// NewDB creates a new postgres db client
func NewDB(credentialsJSON json.RawMessage) (*DB, error) {
	return newDB(credentialsJSON, 0)
}

func newDB(credentialsJSON json.RawMessage, connectTimeout time.Duration) (*DB, error) {
	if connectTimeout < 0 || connectTimeout%time.Second != 0 {
		return nil, errors.New("postgres connect timeout must be a non-negative whole number of seconds")
	}
	var config Config
	err := config.Parse(credentialsJSON)
	if err != nil {
		return nil, err
	}

	tunnelCloser := sshtunnel.NoTunnelCloser
	if config.TunnelInfo != nil {
		tunnel, err := sshtunnel.NewTcpTunnel(*config.TunnelInfo, config.Host, config.Port)
		if err != nil {
			return nil, err
		}
		tunnelCloser = tunnel.Close
		// Update the remote host and port to the tunnel's host and port
		config.Host = tunnel.Host()
		config.Port = tunnel.Port()
	}

	// Open through a pq connector with a guarded dialer so the dialled IP is
	// checked against the egress policy. When a tunnel is active the driver
	// dials the local tunnel endpoint (loopback), so loopback is allowed then.
	connector, err := pq.NewConnector(config.connectionString(connectTimeout))
	if err != nil {
		return nil, err
	}
	dialer := util.NewGuardedDialer(config.SkipHostValidation || config.TunnelInfo != nil)
	var pool driver.Connector = connector
	if connectTimeout > 0 {
		guard := &sessionConnector{connector, dialer}
		connector.Dialer(guard)
		pool = guard
	} else {
		connector.Dialer(dialer)
	}
	db := sql.OpenDB(pool)

	return &DB{
		DB: base.NewDB(
			db,
			tunnelCloser,
			base.WithGoquDialect(base.NewGoquDialect(DatabaseType, GoquDialectOptions(), GoquExpressions())),
			base.WithColumnTypeMappings(getColumnTypeMappings(config)),
			base.WithJsonRowMapper(getJonRowMapper(config)),
		),
	}, nil
}

func init() {
	sqlconnect.RegisterDBFactoryWithOptions(DatabaseType, func(credentialsJSON json.RawMessage, opts sqlconnect.DBFactoryOptions) (sqlconnect.DB, error) {
		return newDB(credentialsJSON, opts.ConnectTimeout())
	})
}

type DB struct {
	*base.DB
}

func getColumnTypeMappings(config Config) map[string]string {
	if config.UseLegacyMappings {
		return legacyColumnTypeMappings
	}
	return columnTypeMappings
}

func getJonRowMapper(config Config) func(databaseTypeName string, value any) any {
	if config.UseLegacyMappings {
		return legacyJsonRowMapper
	}
	return jsonRowMapper
}
