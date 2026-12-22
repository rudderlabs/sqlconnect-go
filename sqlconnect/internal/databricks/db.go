package databricks

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	databricks "github.com/databricks/databricks-sql-go"
	"github.com/samber/lo"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/base"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/sshtunnel"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

const (
	DatabaseType = "databricks"

	oauthTimeout = 30 * time.Second
)

// NewDB creates a new databricks db client
func NewDB(configJson json.RawMessage) (*DB, error) {
	return newDB(configJson, nil)
}

func newDB(configJson json.RawMessage, dialControl util.DialControl) (*DB, error) {
	var config Config
	err := config.Parse(configJson)
	if err != nil {
		return nil, err
	}
	if dialControl != nil && config.TunnelInfo != nil {
		return nil, errors.New("dial control is not supported over an ssh tunnel") // the bastion dials the warehouse, out of reach
	}

	opts := newOpts(
		databricks.WithServerHostname(config.Host),
		databricks.WithPort(config.Port),
		databricks.WithHTTPPath(config.Path),
		databricks.WithInitialNamespace(config.Catalog, config.Schema),
		databricks.WithRetries(
			config.RetryAttempts,
			config.MinRetryWaitTime,
			config.MaxRetryWaitTime,
		),
		databricks.WithTimeout(config.Timeout),
		databricks.WithSessionParams(config.SessionParams),
		databricks.WithUserAgentEntry("Rudderstack"),
	)
	tunnelCloser := sshtunnel.NoTunnelCloser
	var guardedTransport *http.Transport
	if config.TunnelInfo != nil {
		tunnel, err := sshtunnel.NewSocks5Tunnel(*config.TunnelInfo)
		if err != nil {
			return nil, err
		}
		tunnelCloser = tunnel.Close
		// Use a custom http transport in the client to route the connection through the tunnel's socks5 proxy
		opts = append(opts, databricks.WithTransport(sshtunnel.Socks5HTTPTransport(tunnel.Host(), tunnel.Port())))
	} else {
		// No tunnel: guard the HTTPS transport's dialer so the dialled IP is
		// checked against the egress policy.
		guardedTransport = util.GuardedHTTPTransport(config.SkipHostValidation, dialControl)
		opts = append(opts, databricks.WithTransport(guardedTransport))
	}
	switch {
	case config.UseOAuth && dialControl != nil && guardedTransport != nil && config.OAuthClientID != "" && config.OAuthClientSecret != "":
		client := &http.Client{Transport: guardedTransport, Timeout: oauthTimeout}
		opts = append(opts, databricks.WithAuthenticator(newM2MAuthenticator(config.OAuthClientID, config.OAuthClientSecret, config.Host, client)))
	case config.UseOAuth:
		opts = append(opts, databricks.WithClientCredentials(config.OAuthClientID, config.OAuthClientSecret))
	default:
		opts = append(opts, databricks.WithAccessToken(config.Token))
	}

	connector, err := databricks.NewConnector(opts...)
	if err != nil {
		return nil, err
	}

	db := sql.OpenDB(connector)
	db.SetConnMaxIdleTime(config.MaxConnIdleTime)

	return &DB{
		DB: base.NewDB(
			db,
			tunnelCloser,
			base.WithDialect(newDialect()),
			base.WithColumnTypeMapper(getColumnTypeMapper(config)),
			base.WithJsonRowMapper(getJonRowMapper(config)),
			base.WithSQLCommandsOverride(func(cmds base.SQLCommands) base.SQLCommands {
				cmds.CurrentCatalog = func() string {
					return "SELECT current_catalog()"
				}
				cmds.ListCatalogs = func() (string, string) {
					return "SHOW CATALOGS", "catalog"
				}
				cmds.ListSchemas = func(catalog base.UnquotedIdentifier) (string, string) {
					if catalog != "" {
						return fmt.Sprintf("SHOW SCHEMAS IN `%[1]s`", catalog), "schema_name"
					}
					return "SHOW SCHEMAS", "schema_name"
				}
				cmds.SchemaExists = func(catalog, schema base.UnquotedIdentifier) string {
					if catalog != "" {
						return fmt.Sprintf("SHOW SCHEMAS IN `%[1]s` LIKE '%[2]s'", catalog, base.EscapeSqlString(schema))
					}
					return fmt.Sprintf(`SHOW SCHEMAS LIKE '%s'`, base.EscapeSqlString(schema))
				}

				cmds.CreateTestTable = func(table base.QuotedIdentifier) string {
					return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %[1]s (c1 INT, c2 STRING)", table)
				}
				cmds.ListTables = func(catalog, schema base.UnquotedIdentifier, prefix string) []lo.Tuple2[string, string] {
					var qualifier string
					if catalog != "" {
						qualifier = fmt.Sprintf("`%[1]s`.`%[2]s`", base.EscapeSqlString(catalog), base.EscapeSqlString(schema))
					} else {
						qualifier = fmt.Sprintf("`%s`", base.EscapeSqlString(schema))
					}
					if prefix != "" {
						return []lo.Tuple2[string, string]{
							{A: fmt.Sprintf("SHOW TABLES IN %[1]s LIKE '%[2]s'", qualifier, prefix+"*"), B: "tableName"},
						}
					}
					return []lo.Tuple2[string, string]{
						{A: fmt.Sprintf("SHOW TABLES IN %[1]s", qualifier), B: "tableName"},
					}
				}
				cmds.TableExists = func(catalog, schema, table base.UnquotedIdentifier) string {
					if catalog != "" {
						return fmt.Sprintf("SHOW TABLES IN `%[1]s`.`%[2]s` LIKE '%[3]s'", catalog, schema, base.EscapeSqlString(table))
					}
					return fmt.Sprintf("SHOW TABLES IN `%[1]s` LIKE '%[2]s'", schema, base.EscapeSqlString(table))
				}
				cmds.ListColumns = func(catalog, schema, table base.UnquotedIdentifier) (string, string, string) {
					if catalog == "" {
						return fmt.Sprintf("DESCRIBE TABLE `%[1]s`.`%[2]s`", schema, table), "col_name", "data_type"
					}
					return fmt.Sprintf("DESCRIBE TABLE `%[1]s`.`%[2]s`.`%[3]s`", catalog, schema, table), "col_name", "data_type"
				}
				cmds.RenameTable = func(schema, oldName, newName base.QuotedIdentifier) string {
					return fmt.Sprintf("ALTER TABLE %[1]s.%[2]s RENAME TO %[1]s.%[3]s", schema, oldName, newName)
				}
				return cmds
			}),
		),
		skipColumnNormalization: config.SkipColumnNormalization,
	}, nil
}

func init() {
	sqlconnect.RegisterDBFactoryWithOptions(DatabaseType, func(credentialsJSON json.RawMessage, opts sqlconnect.DBFactoryOptions) (sqlconnect.DB, error) {
		return newDB(credentialsJSON, opts.DialControl())
	})
}

type DB struct {
	*base.DB
	skipColumnNormalization bool
}

func getColumnTypeMapper(config Config) func(base.ColumnType) string {
	if config.UseLegacyMappings {
		return legacyColumnTypeMapper
	}
	return columnTypeMapper
}

func getJonRowMapper(config Config) func(databaseTypeName string, value any) any {
	if config.UseLegacyMappings {
		return legacyJsonRowMapper
	}
	return jsonRowMapper
}

// This is required because databricks connection option types are unexported...
func newOpts[T any](args ...T) []T {
	var slice []T
	slice = append(slice, args...)
	return slice
}
