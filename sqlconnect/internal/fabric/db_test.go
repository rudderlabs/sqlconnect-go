package fabric

import (
	"context"
	"encoding/json"
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/base"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

func TestNewDBBuildsAzureADConnector(t *testing.T) {
	db, err := NewDB(json.RawMessage(`{
		"host":"8.8.8.8", "database":"warehouse", "tenantId":"tenant",
		"clientId":"client", "clientSecret":"secret"
	}`))
	require.NoError(t, err)
	require.NotNil(t, db.SqlDB())
	require.NoError(t, db.Close())
}

func TestFabricSQLCommands(t *testing.T) {
	commands := fabricSQLCommands(base.SQLCommands{})
	require.Equal(t, "SELECT DB_NAME()", commands.CurrentCatalog())
	listCatalogs, catalogColumn := commands.ListCatalogs()
	require.Equal(t, "SELECT name FROM sys.databases WHERE name <> 'master'", listCatalogs)
	require.Equal(t, "name", catalogColumn)
	require.Equal(t, `IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'sch''ema') EXEC(N'CREATE SCHEMA "sch''ema"')`, commands.CreateSchema(`"sch'ema"`))
	require.Equal(t, `IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'sch''"ema') EXEC(N'CREATE SCHEMA "sch''""ema"')`, commands.CreateSchema(`"sch'""ema"`))
	require.Equal(t, `IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'sales.eu') EXEC(N'CREATE SCHEMA "sales.eu"')`, commands.CreateSchema(`"sales.eu"`))
	require.Equal(t,
		"DECLARE @dropStatements NVARCHAR(MAX) = N''; "+
			`SELECT @dropStatements += N'DROP VIEW '+QUOTENAME(TABLE_SCHEMA)+N'.'+QUOTENAME(TABLE_NAME)+N';' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = N'sch''"ema' AND TABLE_TYPE = N'VIEW'; `+
			`SELECT @dropStatements += N'DROP TABLE '+QUOTENAME(TABLE_SCHEMA)+N'.'+QUOTENAME(TABLE_NAME)+N';' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = N'sch''"ema' AND TABLE_TYPE = N'BASE TABLE'; `+
			`EXEC sp_executesql @dropStatements; DROP SCHEMA "sch'""ema"`,
		commands.DropSchema(`"sch'""ema"`),
	)
	require.Equal(t,
		"DECLARE @dropStatements NVARCHAR(MAX) = N''; "+
			"SELECT @dropStatements += N'DROP VIEW '+QUOTENAME(TABLE_SCHEMA)+N'.'+QUOTENAME(TABLE_NAME)+N';' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = N'tmp.prod' AND TABLE_TYPE = N'VIEW'; "+
			"SELECT @dropStatements += N'DROP TABLE '+QUOTENAME(TABLE_SCHEMA)+N'.'+QUOTENAME(TABLE_NAME)+N';' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = N'tmp.prod' AND TABLE_TYPE = N'BASE TABLE'; "+
			`EXEC sp_executesql @dropStatements; DROP SCHEMA "tmp.prod"`,
		commands.DropSchema(`"tmp.prod"`),
	)
	require.Equal(t, `IF OBJECT_ID(N'"schema"."table"', N'U') IS NULL CREATE TABLE "schema"."table" (c1 INT, c2 VARCHAR(255))`, commands.CreateTestTable(`"schema"."table"`))
	require.Equal(t, `EXEC sp_rename N'"schema"."old"', N'new', N'OBJECT'`, commands.RenameTable(`"schema"`, `"old"`, `"new"`))
	require.Equal(t, `EXEC sp_rename N'"schema"."old"', N'v1.2', N'OBJECT'`, commands.RenameTable(`"schema"`, `"old"`, `"v1.2"`))
}

func TestEffectiveBootstrapTimeout(t *testing.T) {
	require.Equal(t, defaultBootstrapTimeout, effectiveBootstrapTimeout(0))
	require.Equal(t, defaultBootstrapTimeout, effectiveBootstrapTimeout(-time.Second))
	require.Equal(t, 45*time.Second, effectiveBootstrapTimeout(45*time.Second))
}

func TestFabricCatalogMetadataCommandsGuardMissingCatalogs(t *testing.T) {
	commands := fabricSQLCommands(base.SQLCommands{})

	listSchemas, schemaColumn := commands.ListSchemas("missing]'catalog")
	require.Equal(t, "schema_name", schemaColumn)
	require.Equal(t, `IF DB_ID(N'missing]''catalog') IS NULL SELECT CAST(NULL AS NVARCHAR(128)) AS schema_name WHERE 1 = 0 ELSE EXEC(N'SELECT SCHEMA_NAME AS schema_name FROM "missing]''catalog".INFORMATION_SCHEMA.SCHEMATA')`, listSchemas)

	require.Equal(t, `IF DB_ID(N'missing') IS NULL SELECT CAST(NULL AS NVARCHAR(128)) AS schema_name WHERE 1 = 0 ELSE EXEC(N'SELECT SCHEMA_NAME AS schema_name FROM "missing".INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ''public''')`, commands.SchemaExists("missing", "public"))
	require.Equal(t, `IF DB_ID(N'missing') IS NULL SELECT CAST(NULL AS NVARCHAR(128)) AS table_name WHERE 1 = 0 ELSE EXEC(N'SELECT TABLE_NAME AS table_name FROM "missing".INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ''public'' AND TABLE_NAME = ''events''')`, commands.TableExists("missing", "public", "events"))

	tables := commands.ListTables("missing", "public", "ev")
	require.Len(t, tables, 1)
	require.Equal(t, "table_name", tables[0].B)
	require.Equal(t, `IF DB_ID(N'missing') IS NULL SELECT CAST(NULL AS NVARCHAR(128)) AS table_name WHERE 1 = 0 ELSE EXEC(N'SELECT TABLE_NAME AS table_name FROM "missing".INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ''public'' AND TABLE_NAME LIKE ''ev%'' ESCAPE ''~''')`, tables[0].A)

	tables = commands.ListTables("", "public", "a[1]_50%~'")
	require.Len(t, tables, 1)
	require.Equal(t, `SELECT TABLE_NAME AS table_name FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'public' AND TABLE_NAME LIKE 'a~[1]~_50~%~~''%' ESCAPE '~'`, tables[0].A)

	listColumns, nameColumn, typeColumn := commands.ListColumns("missing", "public", "events")
	require.Equal(t, "column_name", nameColumn)
	require.Equal(t, "data_type", typeColumn)
	require.Equal(t, `IF DB_ID(N'missing') IS NULL SELECT CAST(NULL AS NVARCHAR(128)) AS column_name, CAST(NULL AS NVARCHAR(128)) AS data_type WHERE 1 = 0 ELSE EXEC(N'SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type FROM "missing".INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ''public'' AND TABLE_NAME = ''events'' ORDER BY ORDINAL_POSITION ASC')`, listColumns)
}

func TestDialControl(t *testing.T) {
	open := func(t *testing.T, opts ...sqlconnect.DBOption) sqlconnect.DB {
		db, err := sqlconnect.NewDB(DatabaseType, json.RawMessage(`{"host":"192.0.2.10","database":"warehouse","tenantId":"tenant","clientId":"client","clientSecret":"secret"}`), opts...)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	ping := func(db sqlconnect.DB) error {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		return db.PingContext(ctx)
	}

	t.Run("refuses the dialed IP", func(t *testing.T) {
		denied := errors.New("denied")
		var seen []string
		err := ping(open(t, sqlconnect.WithDialControl(func(_, address string, _ syscall.RawConn) error {
			seen = append(seen, address)
			return denied
		})))
		require.ErrorIs(t, err, denied)
		require.Equal(t, []string{"192.0.2.10:1433"}, seen)
	})

	t.Run("applies the egress policy with a control", func(t *testing.T) {
		db := open(t, sqlconnect.WithDialControl(func(string, string, syscall.RawConn) error { return nil })) // config parsing checks the policy too, so set it after
		require.NoError(t, sqlconnect.SetEgressPolicy([]string{"192.0.2.10/32"}))
		t.Cleanup(func() { _ = sqlconnect.SetEgressPolicy(nil) })
		var blocked *util.BlockedHostError
		require.ErrorAs(t, ping(db), &blocked)
	})
}
