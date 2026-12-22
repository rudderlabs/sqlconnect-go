package fabric

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/microsoft/go-mssqldb/azuread"
	"github.com/samber/lo"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/base"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/sshtunnel"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

const DatabaseType = "fabric"

// NewDB creates a Microsoft Fabric SQL endpoint client.
func NewDB(configJSON json.RawMessage) (*DB, error) {
	return newDB(configJSON, nil)
}

func newDB(configJSON json.RawMessage, dialControl util.DialControl) (*DB, error) {
	var config Config
	if err := config.Parse(configJSON); err != nil {
		return nil, err
	}
	if config.FabricWorkspaceID != "" {
		ctx, cancel := context.WithTimeout(context.Background(), effectiveBootstrapTimeout(config.Timeout))
		defer cancel()
		if err := defaultBootstrapper.bootstrap(ctx, config); err != nil {
			return nil, err
		}
	}

	connector, err := azuread.NewConnector(config.ConnectionString())
	if err != nil {
		return nil, fmt.Errorf("creating Entra SQL connector: %w", err)
	}
	if dialControl != nil {
		// The driver dials every resolved IP, and any server redirect, through this dialer.
		connector.Dialer = util.NewGuardedDialer(false, dialControl)
	}
	db := sql.OpenDB(connector)

	return &DB{DB: base.NewDB(
		db,
		sshtunnel.NoTunnelCloser,
		base.WithDialect(newDialect()),
		base.WithColumnTypeMapper(columnTypeMapper),
		base.WithJsonRowMapper(jsonRowMapper),
		base.WithSQLCommandsOverride(fabricSQLCommands),
	)}, nil
}

func init() {
	sqlconnect.RegisterDBFactoryWithOptions(DatabaseType, func(credentialsJSON json.RawMessage, opts sqlconnect.DBFactoryOptions) (sqlconnect.DB, error) {
		return newDB(credentialsJSON, opts.DialControl())
	})
}

type DB struct {
	*base.DB
}

func effectiveBootstrapTimeout(configured time.Duration) time.Duration {
	if configured > 0 {
		return configured
	}
	return defaultBootstrapTimeout
}

func fabricSQLCommands(cmds base.SQLCommands) base.SQLCommands {
	cmds.CurrentCatalog = func() string { return "SELECT DB_NAME()" }
	cmds.ListCatalogs = func() (string, string) { return "SELECT name FROM sys.databases WHERE name <> 'master'", "name" }
	cmds.CreateSchema = func(schema base.QuotedIdentifier) string {
		quoted := base.EscapeSqlString(base.UnquotedIdentifier(schema))
		return fmt.Sprintf("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'%[1]s') EXEC(N'CREATE SCHEMA %[2]s')", base.EscapeSqlString(base.UnquotedIdentifier(unquoteFabricIdentifier(string(schema)))), quoted)
	}
	cmds.ListSchemas = func(catalog base.UnquotedIdentifier) (string, string) {
		stmt := "SELECT SCHEMA_NAME AS schema_name FROM INFORMATION_SCHEMA.SCHEMATA"
		return catalogMetadataQuery(catalog, stmt, "schema_name"), "schema_name"
	}
	cmds.SchemaExists = func(catalog, schema base.UnquotedIdentifier) string {
		stmt := fmt.Sprintf("SELECT SCHEMA_NAME AS schema_name FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = '%s'", base.EscapeSqlString(schema))
		return catalogMetadataQuery(catalog, stmt, "schema_name")
	}
	cmds.DropSchema = func(schema base.QuotedIdentifier) string {
		schemaName := base.EscapeSqlString(base.UnquotedIdentifier(unquoteFabricIdentifier(string(schema))))
		return fmt.Sprintf(
			"DECLARE @dropStatements NVARCHAR(MAX) = N''; "+
				"SELECT @dropStatements += N'DROP VIEW '+QUOTENAME(TABLE_SCHEMA)+N'.'+QUOTENAME(TABLE_NAME)+N';' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = N'%[1]s' AND TABLE_TYPE = N'VIEW'; "+
				"SELECT @dropStatements += N'DROP TABLE '+QUOTENAME(TABLE_SCHEMA)+N'.'+QUOTENAME(TABLE_NAME)+N';' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = N'%[1]s' AND TABLE_TYPE = N'BASE TABLE'; "+
				"EXEC sp_executesql @dropStatements; DROP SCHEMA %[2]s",
			schemaName,
			schema,
		)
	}
	cmds.CreateTestTable = func(table base.QuotedIdentifier) string {
		literal := base.EscapeSqlString(base.UnquotedIdentifier(table))
		return fmt.Sprintf("IF OBJECT_ID(N'%[1]s', N'U') IS NULL CREATE TABLE %[2]s (c1 INT, c2 VARCHAR(255))", literal, table)
	}
	cmds.ListTables = func(catalog, schema base.UnquotedIdentifier, prefix string) []lo.Tuple2[string, string] {
		stmt := fmt.Sprintf("SELECT TABLE_NAME AS table_name FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '%s'", base.EscapeSqlString(schema))
		if prefix != "" {
			pattern := escapeLikePattern(prefix) + "%"
			stmt += fmt.Sprintf(" AND TABLE_NAME LIKE '%s' ESCAPE '~'", base.EscapeSqlString(base.UnquotedIdentifier(pattern)))
		}
		return []lo.Tuple2[string, string]{{A: catalogMetadataQuery(catalog, stmt, "table_name"), B: "table_name"}}
	}
	cmds.TableExists = func(catalog, schema, table base.UnquotedIdentifier) string {
		stmt := fmt.Sprintf("SELECT TABLE_NAME AS table_name FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'", base.EscapeSqlString(schema), base.EscapeSqlString(table))
		return catalogMetadataQuery(catalog, stmt, "table_name")
	}
	cmds.ListColumns = func(catalog, schema, table base.UnquotedIdentifier) (string, string, string) {
		stmt := fmt.Sprintf("SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s' ORDER BY ORDINAL_POSITION ASC", base.EscapeSqlString(schema), base.EscapeSqlString(table))
		return catalogMetadataQuery(catalog, stmt, "column_name", "data_type"), "column_name", "data_type"
	}
	cmds.RenameTable = func(schema, oldName, newName base.QuotedIdentifier) string {
		oldTable := base.EscapeSqlString(base.UnquotedIdentifier(string(schema) + "." + string(oldName)))
		newTable := base.EscapeSqlString(base.UnquotedIdentifier(unquoteFabricIdentifier(string(newName))))
		return fmt.Sprintf("EXEC sp_rename N'%s', N'%s', N'OBJECT'", oldTable, newTable)
	}
	return cmds
}

func catalogMetadataQuery(catalog base.UnquotedIdentifier, stmt string, columns ...string) string {
	if catalog == "" {
		return stmt
	}

	quotedCatalog := (base.Dialect{}).QuoteIdentifier(string(catalog))
	qualifiedStmt := strings.Replace(stmt, "INFORMATION_SCHEMA.", quotedCatalog+".INFORMATION_SCHEMA.", 1)
	emptyColumns := make([]string, 0, len(columns))
	for _, column := range columns {
		emptyColumns = append(emptyColumns, fmt.Sprintf("CAST(NULL AS NVARCHAR(128)) AS %s", column))
	}
	return fmt.Sprintf(
		"IF DB_ID(N'%s') IS NULL SELECT %s WHERE 1 = 0 ELSE EXEC(N'%s')",
		base.EscapeSqlString(catalog),
		strings.Join(emptyColumns, ", "),
		base.EscapeSqlString(base.UnquotedIdentifier(qualifiedStmt)),
	)
}

func unquoteFabricIdentifier(value string) string {
	if len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' {
		return strings.ReplaceAll(value[1:len(value)-1], `""`, `"`)
	}
	return value
}

func escapeLikePattern(value string) string {
	return strings.NewReplacer("~", "~~", "%", "~%", "_", "~_", "[", "~[").Replace(value)
}
