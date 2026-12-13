package redshift

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lib/pq" // postgres driver
	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/base"
	redshiftdriver "github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/redshift/driver"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/sshtunnel"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

const (
	DatabaseType = "redshift"
)

// NewDB creates a new redshift db client
func NewDB(credentialsJSON json.RawMessage) (*DB, error) {
	var (
		db  *sql.DB
		err error
	)
	useLegacyMappings := gjson.GetBytes(credentialsJSON, "useLegacyMappings").Bool()
	tunnelCloser := sshtunnel.NoTunnelCloser
	// Use the SDK if the credentials are for the SDK
	if configType := gjson.GetBytes(credentialsJSON, "type").Str; configType == RedshiftDataConfigType {
		db, err = newRedshiftDataDB(credentialsJSON)
	} else {
		db, tunnelCloser, err = newPostgresDB(credentialsJSON)
	}
	if err != nil {
		return nil, err
	}
	var caseSensitive string

	func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = db.QueryRowContext(ctx, "show enable_case_sensitive_identifier").Scan(&caseSensitive)
	}()

	d := newDialect(DialectConfig{EnableCaseSensitiveIdentifier: caseSensitive == "on"})
	return &DB{
		DB: base.NewDB(
			db,
			tunnelCloser,
			base.WithDialect(d),
			base.WithColumnTypeMappings(getColumnTypeMappings(useLegacyMappings)),
			base.WithJsonRowMapper(getJonRowMapper(useLegacyMappings)),
			base.WithSQLCommandsOverride(func(cmds base.SQLCommands) base.SQLCommands {
				cmds.CurrentCatalog = func() string {
					return "SELECT current_database()"
				}
				cmds.ListCatalogs = func() (string, string) {
					// svv_redshift_databases already filters template0, template1, padb_harvest, and awsdatacatalog
					// We explicitly filter padb_harvest for clarity and as a safety measure
					// The 'dev' database is the default user database and should be included
					return `SELECT database_name FROM svv_redshift_databases
							WHERE database_name <> 'padb_harvest'`, "database_name"
				}
				cmds.ListSchemas = func(catalog base.UnquotedIdentifier) (string, string) {
					stmt := "SELECT schema_name FROM svv_all_schemas"
					if catalog != "" {
						stmt += fmt.Sprintf(" WHERE database_name = '%[1]s'", base.EscapeSqlString(catalog))
					}
					return stmt, "schema_name"
				}
				cmds.SchemaExists = func(catalog, schema base.UnquotedIdentifier) string {
					stmt := fmt.Sprintf("SELECT schema_name FROM svv_all_schemas WHERE schema_name = '%[1]s'", base.EscapeSqlString(schema))
					if catalog != "" {
						stmt += fmt.Sprintf(" AND database_name = '%[1]s'", base.EscapeSqlString(catalog))
					}
					return stmt
				}
				cmds.ListTables = func(catalog, schema base.UnquotedIdentifier, prefix string) []lo.Tuple2[string, string] {
					stmt := fmt.Sprintf("SELECT table_name FROM svv_all_tables WHERE schema_name = '%[1]s'", base.EscapeSqlString(schema))
					if catalog != "" {
						stmt += fmt.Sprintf(" AND database_name = '%[1]s'", base.EscapeSqlString(catalog))
					}
					if prefix != "" {
						stmt += fmt.Sprintf(" AND table_name LIKE '%[1]s'", prefix+"%")
					}
					return []lo.Tuple2[string, string]{
						{A: stmt, B: "table_name"},
					}
				}
				cmds.TableExists = func(catalog, schema, table base.UnquotedIdentifier) string {
					stmt := fmt.Sprintf("SELECT table_name FROM svv_all_tables WHERE schema_name='%[1]s' and table_name = '%[2]s'", base.EscapeSqlString(schema), base.EscapeSqlString(table))
					if catalog != "" {
						stmt += fmt.Sprintf(" AND database_name = '%[1]s'", base.EscapeSqlString(catalog))
					}
					return stmt
				}
				// SHOW COLUMNS reads one table. SVV_ALL_COLUMNS resolves every schema first,
				// so a DROP SCHEMA in any other session fails it with 3F000.
				// AWS documents that SHOW COLUMNS covers local, datashare and external tables, like SVV_ALL_COLUMNS.
				cmds.ListColumns = func(catalog, schema, table base.UnquotedIdentifier) (string, string, string) {
					relation := d.QuoteIdentifier(string(schema)) + "." + d.QuoteIdentifier(string(table))
					if catalog != "" {
						relation = d.QuoteIdentifier(string(catalog)) + "." + relation
					}
					return "SHOW COLUMNS FROM TABLE " + relation, "column_name", "data_type"
				}
				return cmds
			}),
		),
	}, nil
}

func newPostgresDB(credentialsJSON json.RawMessage) (*sql.DB, func() error, error) {
	var config PostgresConfig
	err := config.Parse(credentialsJSON)
	if err != nil {
		return nil, nil, err
	}
	tunnelCloser := sshtunnel.NoTunnelCloser
	if config.TunnelInfo != nil {
		tunnel, err := sshtunnel.NewTcpTunnel(*config.TunnelInfo, config.Host, config.Port)
		if err != nil {
			return nil, nil, err
		}
		tunnelCloser = tunnel.Close
		// Update the remote host and port to the tunnel's host and port
		config.Host = tunnel.Host()
		config.Port = tunnel.Port()
	}

	// Open through a pq connector with a guarded dialer so the dialled IP is
	// checked against the egress policy. When a tunnel is active the driver
	// dials the local tunnel endpoint (loopback), so loopback is allowed then.
	connector, err := pq.NewConnector(config.ConnectionString())
	if err != nil {
		return nil, nil, err
	}
	connector.Dialer(util.NewGuardedDialer(config.SkipHostValidation || config.TunnelInfo != nil))
	db := sql.OpenDB(connector)
	return db, tunnelCloser, nil
}

func newRedshiftDataDB(credentialsJSON json.RawMessage) (*sql.DB, error) {
	var config Config
	err := config.Parse(credentialsJSON)
	if err != nil {
		return nil, err
	}
	cfg := redshiftdriver.RedshiftConfig{
		ClusterIdentifier:   config.ClusterIdentifier,
		Database:            config.Database,
		DbUser:              config.User,
		WorkgroupName:       config.WorkgroupName,
		SecretsARN:          config.SecretsARN,
		Region:              config.Region,
		AccessKeyID:         config.AccessKeyID,
		SharedConfigProfile: config.SharedConfigProfile,
		SecretAccessKey:     config.SecretAccessKey,
		SessionToken:        config.SessionToken,
		RoleARN:             config.RoleARN,
		ExternalID:          config.ExternalID,
		RoleARNExpiry:       config.RoleARNExpiry,
		Timeout:             config.Timeout,
		MinPolling:          config.MinPolling,
		MaxPolling:          config.MaxPolling,
		RetryMaxAttempts:    config.RetryMaxAttempts,
	}
	connector := redshiftdriver.NewRedshiftConnector(cfg)

	return sql.OpenDB(connector), nil
}

func init() {
	sqlconnect.RegisterDBFactory(DatabaseType, func(credentialsJSON json.RawMessage) (sqlconnect.DB, error) {
		return NewDB(credentialsJSON)
	})
}

type DB struct {
	*base.DB
}

func getColumnTypeMappings(useLegacyMappings bool) map[string]string {
	if useLegacyMappings {
		return legacyColumnTypeMappings
	}
	return columnTypeMappings
}

func getJonRowMapper(useLegacyMappings bool) func(databaseTypeName string, value any) any {
	if useLegacyMappings {
		return legacyJsonRowMapper
	}
	return jsonRowMapper
}
