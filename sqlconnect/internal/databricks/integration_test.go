package databricks_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/databricks"
	integrationtest "github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/integration_test"
)

func TestDatabricksDB(t *testing.T) {
	configJSON, ok := os.LookupEnv("DATABRICKS_TEST_ENVIRONMENT_CREDENTIALS")
	if !ok {
		if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
			t.Fatal("DATABRICKS_TEST_ENVIRONMENT_CREDENTIALS environment variable not set")
		}
		t.Skip("skipping databricks integration test due to lack of a test environment")
	}

	t.Run("with catalog", func(t *testing.T) {
		configJSON, err := sjson.Set(configJSON, "retryAttempts", 4)
		require.NoError(t, err, "failed to set retryAttempts")
		configJSON, err = sjson.Set(configJSON, "minRetryWaitTime", time.Second)
		require.NoError(t, err, "failed to set minRetryWaitTime")
		configJSON, err = sjson.Set(configJSON, "maxRetryWaitTime", 30*time.Second)
		require.NoError(t, err, "failed to set maxRetryWaitTime")
		configJSON, err = sjson.Set(configJSON, "catalog", "sqlconnect")
		require.NoError(t, err, "failed to set catalog")
		_, err = sqlconnect.NewDB(databricks.DatabaseType, []byte(configJSON))
		require.NoError(t, err, "failed to create db")

		integrationtest.TestDatabaseScenarios(
			t,
			databricks.DatabaseType,
			[]byte(configJSON),
			strings.ToLower,
			integrationtest.Options{
				LegacySupport:                  true,
				SpecialCharactersInQuotedTable: "`-",
			},
		)
	})

	t.Run("with oauth", func(t *testing.T) {
		oauthConfigJSON, ok := os.LookupEnv("DATABRICKS_OAUTH_TEST_ENVIRONMENT_CREDENTIALS")
		if !ok {
			if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
				t.Fatal("DATABRICKS_OAUTH_TEST_ENVIRONMENT_CREDENTIALS environment variable not set")
			}
			t.Skip("skipping databricks ouath integration test due to lack of a test environment")
		}
		configJSON, err := sjson.Set(oauthConfigJSON, "useOauth", true)
		require.NoError(t, err, "failed to set useOauth")
		_, err = sqlconnect.NewDB(databricks.DatabaseType, []byte(configJSON))
		require.NoError(t, err, "failed to create db")

		integrationtest.TestDatabaseScenarios(
			t,
			databricks.DatabaseType,
			[]byte(configJSON),
			strings.ToLower,
			integrationtest.Options{
				LegacySupport:                  true,
				SpecialCharactersInQuotedTable: "_A",
			},
		)

		t.Run("through a dial control", func(t *testing.T) {
			var calls atomic.Int64
			db, err := sqlconnect.NewDB(databricks.DatabaseType, []byte(configJSON), sqlconnect.WithDialControl(func(string, string, syscall.RawConn) error {
				calls.Add(1)
				return nil
			}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			require.NoError(t, db.PingContext(ctx))
			require.Positive(t, calls.Load(), "the oauth and query requests should go through the control")
		})

		t.Run("through a refusing dial control", func(t *testing.T) {
			configJSON, err := sjson.Set(configJSON, "retryAttempts", 1)
			require.NoError(t, err)
			db, err := sqlconnect.NewDB(databricks.DatabaseType, []byte(configJSON), sqlconnect.WithDialControl(func(string, string, syscall.RawConn) error {
				return errors.New("refused")
			}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			err = db.PingContext(ctx)
			require.Error(t, err)
			// azure hosts request the token straight away, the others look its endpoint up first
			require.Regexp(t, `/oidc/[^"]*": dial tcp [^ ]+: refused`, err.Error(), "the oauth request should be refused before any query")
		})
	})

	t.Run("default catalog", func(t *testing.T) {
		configJSON, err := sjson.Set(configJSON, "catalog", "hive_metastore")
		require.NoError(t, err, "failed to set catalog")
		_, err = sqlconnect.NewDB(databricks.DatabaseType, []byte(configJSON))
		require.NoError(t, err, "failed to create db")

		integrationtest.TestDatabaseScenarios(
			t,
			databricks.DatabaseType,
			[]byte(configJSON),
			strings.ToLower,
			integrationtest.Options{
				LegacySupport:                  true,
				SpecialCharactersInQuotedTable: "_A", // No special characters allowed
			},
		)

		integrationtest.TestSshTunnelScenarios(t, databricks.DatabaseType, []byte(configJSON))
	})

	t.Run("without catalog", func(t *testing.T) {
		configJSON, err := sjson.Set(configJSON, "catalog", "")
		require.NoError(t, err, "failed to set catalog")
		_, err = sqlconnect.NewDB(databricks.DatabaseType, []byte(configJSON))
		require.NoError(t, err, "failed to create db")

		integrationtest.TestDatabaseScenarios(
			t,
			databricks.DatabaseType,
			[]byte(configJSON),
			strings.ToLower,
			integrationtest.Options{
				LegacySupport:                  true,
				SpecialCharactersInQuotedTable: "_A",
			},
		)
	})
}
