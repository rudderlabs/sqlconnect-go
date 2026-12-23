package redshift_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	integrationtest "github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/integration_test"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/redshift"
)

func TestRedshiftDB(t *testing.T) {
	t.Run("postgres driver", func(t *testing.T) {
		configJSON, ok := os.LookupEnv("REDSHIFT_TEST_ENVIRONMENT_CREDENTIALS")
		if !ok {
			if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
				t.Fatal("REDSHIFT_TEST_ENVIRONMENT_CREDENTIALS environment variable not set")
			}
			t.Skip("skipping redshift postgres driver integration test due to lack of a test environment")
		}

		integrationtest.TestDatabaseScenarios(
			t,
			redshift.DatabaseType,
			[]byte(configJSON),
			strings.ToLower,
			integrationtest.Options{
				LegacySupport: true,
				ExtraTests:    ExtraTests,
			},
		)

		integrationtest.TestSshTunnelScenarios(t, redshift.DatabaseType, []byte(configJSON))
	})

	t.Run("redshift data driver", func(t *testing.T) {
		testCases := []struct {
			name           string
			credentialsKey string
		}{
			{
				name:           "with AccessKeyID and cfg.SecretAccessKey",
				credentialsKey: "REDSHIFT_DATA_TEST_ENVIRONMENT_CREDENTIALS",
			},
			{
				name:           "with RoleARN",
				credentialsKey: "REDSHIFT_DATA_TEST_ENVIRONMENT_ROLE_ARN_CREDENTIALS",
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				configJSON, ok := os.LookupEnv(tc.credentialsKey)
				if !ok {
					if os.Getenv("FORCE_RUN_INTEGRATION_TESTS") == "true" {
						t.Fatalf("%s environment variable not set", tc.credentialsKey)
					}
					t.Skipf("skipping redshift data driver integration test (%s) due to lack of a test environment", tc.name)
				}

				integrationtest.TestDatabaseScenarios(
					t,
					redshift.DatabaseType,
					[]byte(configJSON),
					strings.ToLower,
					integrationtest.Options{
						LegacySupport: true,
						ExtraTests:    ExtraTests,
					},
				)
			})
		}
	})
}

func ExtraTests(t *testing.T, db sqlconnect.DB) {
	integrationtest.TestListColumnsAfterDropColumn(t, db)

	t.Run("list columns with non schema binding", func(t *testing.T) {
		ctx := context.Background()
		schema := sqlconnect.SchemaRef{Name: integrationtest.GenerateTestSchema(strings.ToLower)}
		err := db.CreateSchema(ctx, schema)
		require.NoErrorf(t, err, "it should be able to create schema")
		nonSchemaBindedView := sqlconnect.NewRelationRef(strings.ToLower("column_mappings_test_vw_ns"), sqlconnect.WithSchema(schema.Name))
		integrationtest.ExecuteStatements(t, db, schema.Name, "testdata/column-mapping-ns-view-test-seed.sql")

		expectedColsJSON, err := os.ReadFile("testdata/column-mapping-test-columns.json")
		require.NoErrorf(t, err, "it should be able to read the column mappings json file")
		var expectedColsMap map[string]string
		err = json.Unmarshal(expectedColsJSON, &expectedColsMap)
		require.NoErrorf(t, err, "it should be able to unmarshal the column mappings json file")
		expectedCols := lo.MapToSlice(expectedColsMap, func(k, v string) sqlconnect.ColumnRef {
			return sqlconnect.ColumnRef{Name: k, Type: v}
		})

		viewExists, err := db.TableExists(ctx, nonSchemaBindedView)
		require.NoError(t, err, "it should be able to check if a table exists")
		require.True(t, viewExists, "it should return true for a view that exists")

		selectViewStmt := sqlconnect.QueryDef{Table: nonSchemaBindedView, OrderBy: &sqlconnect.QueryOrder{Column: strings.ToLower("_order"), Order: "ASC"}}
		selectViewSQL := selectViewStmt.ToSQL(db)

		t.Run("list columns", func(t *testing.T) {
			actualCols, err := db.ListColumns(ctx, nonSchemaBindedView)
			require.NoError(t, err, "it should be able to list columns")
			actualCols = lo.Map(actualCols, func(col sqlconnect.ColumnRef, _ int) sqlconnect.ColumnRef {
				require.NotEmptyf(t, col.RawType, "it should return the raw type for column %q", col.Name)
				col.RawType = ""
				return col
			})
			require.ElementsMatch(t, actualCols, expectedCols, "it should return the correct columns")
		})

		t.Run("list columns for sql query", func(t *testing.T) {
			actualCols, err := db.ListColumnsForSqlQuery(ctx, selectViewSQL)
			actualCols = lo.Map(actualCols, func(col sqlconnect.ColumnRef, _ int) sqlconnect.ColumnRef {
				require.NotEmptyf(t, col.RawType, "it should return the raw type for column %q", col.Name)
				col.RawType = ""
				return col
			})
			require.NoError(t, err, "it should be able to list columns")
			require.ElementsMatch(t, actualCols, expectedCols, "it should return the correct columns")
		})

		table := sqlconnect.NewRelationRef("temp_table", sqlconnect.WithSchema(schema.Name))
		relations := []sqlconnect.RelationRef{table, nonSchemaBindedView}

		t.Run("list columns returns the svv_all_columns names, raw types and order", func(t *testing.T) {
			for _, relation := range relations {
				expected, err := svvAllColumns(ctx, db, relation)
				require.NoErrorf(t, err, "it should be able to read svv_all_columns for %s", relation)
				actual, err := db.ListColumns(ctx, relation)
				require.NoErrorf(t, err, "it should be able to list columns for %s", relation)
				require.Equalf(t, expected, lo.Map(actual, func(col sqlconnect.ColumnRef, _ int) [2]string {
					return [2]string{col.Name, col.RawType}
				}), "it should return the svv_all_columns result for %s", relation)
			}
		})

		t.Run("lookups pass while another session drops schemas", func(t *testing.T) {
			columnCounts := map[sqlconnect.RelationRef]int{}
			for _, relation := range relations {
				cols, err := db.ListColumns(ctx, relation)
				require.NoError(t, err)
				columnCounts[relation] = len(cols)
			}
			dropCtx, stopDropping := context.WithCancel(ctx)
			defer stopDropping()
			var droppers sync.WaitGroup
			drops := make([]int, 2)
			dropErrs := make([]error, 2)
			for i := range dropErrs {
				droppers.Go(func() { drops[i], dropErrs[i] = createAndDropSchemas(dropCtx, db) })
			}

			failures := map[string][]string{}
			record := func(lookup string, err error) {
				if err != nil {
					failures[lookup] = append(failures[lookup], err.Error())
				}
			}
			durations := map[string]time.Duration{}
			timed := func(lookup string, f func() error) {
				start := time.Now()
				record(lookup, f())
				durations[lookup] += time.Since(start)
			}
			var rounds int
			for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); rounds++ {
				for _, relation := range relations {
					timed("ListColumns", func() error {
						cols, err := db.ListColumns(ctx, relation)
						if err == nil && len(cols) != columnCounts[relation] {
							err = fmt.Errorf("%s: %d columns, want %d", relation, len(cols), columnCounts[relation])
						}
						return err
					})
					timed("svv_all_columns", func() error { _, err := svvAllColumns(ctx, db, relation); return err })
				}
				exists, err := db.TableExists(ctx, table)
				if err == nil && !exists {
					err = fmt.Errorf("%s not found", table)
				}
				record("TableExists", err)
				tables, err := db.ListTables(ctx, schema)
				if err == nil && !lo.Contains(tables, table) {
					err = fmt.Errorf("%s not listed", table)
				}
				record("ListTables", err)
			}
			stopDropping()
			droppers.Wait()
			require.NoError(t, errors.Join(dropErrs...), "the dropping sessions should not fail")
			require.Positive(t, lo.Sum(drops), "the other sessions should drop at least one schema during the lookups")

			t.Logf("%d rounds, %d schemas dropped", rounds, lo.Sum(drops))
			for lookup, d := range durations {
				t.Logf("%s took %s per call on average", lookup, d/time.Duration(rounds*len(relations)))
			}
			for lookup, errs := range failures {
				t.Logf("%s failed %d times, first error: %s", lookup, len(errs), errs[0])
			}
			for _, lookup := range []string{"ListColumns", "TableExists", "ListTables"} {
				require.Emptyf(t, failures[lookup], "%s should not fail when another session drops a schema", lookup)
			}
		})
	})
}

func svvAllColumns(ctx context.Context, db sqlconnect.DB, relation sqlconnect.RelationRef) ([][2]string, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf(
		"SELECT column_name, data_type FROM svv_all_columns WHERE schema_name = '%s' AND table_name = '%s' ORDER BY ordinal_position",
		relation.Schema, relation.Name,
	))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var res [][2]string
	for rows.Next() {
		var col [2]string
		if err := rows.Scan(&col[0], &col[1]); err != nil {
			return nil, err
		}
		res = append(res, col)
	}
	return res, rows.Err()
}

// createAndDropSchemas creates a schema with a table and a late-binding view, then drops it, until ctx ends.
func createAndDropSchemas(ctx context.Context, db sqlconnect.DB) (int, error) {
	var drops int
	for ctx.Err() == nil {
		schema := sqlconnect.SchemaRef{Name: integrationtest.GenerateTestSchema(strings.ToLower)}
		quoted := db.QuoteIdentifier(schema.Name)
		err := db.CreateSchema(ctx, schema)
		if err == nil {
			_, err = db.ExecContext(ctx, "CREATE TABLE "+quoted+".t (a INT)")
		}
		if err == nil {
			_, err = db.ExecContext(ctx, "CREATE VIEW "+quoted+".v AS SELECT a FROM "+quoted+".t WITH NO SCHEMA BINDING")
		}
		err = errors.Join(err, db.DropSchema(context.WithoutCancel(ctx), schema))
		// After the stop, the loop ends and ignores the error, because the stop can cut a statement.
		// A cut statement can leave the schema; the weekly sweeper drops leftover tsqlcon_ schemas.
		switch {
		case err == nil:
			drops++
		case ctx.Err() == nil:
			return drops, err
		}
	}
	return drops, nil
}
