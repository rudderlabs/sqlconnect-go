package driver

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

func TestBigQueryConfiguredStatementDeadline(t *testing.T) {
	const (
		project       = "test-project"
		queryPath     = "/projects/" + project + "/queries"
		resultPath    = queryPath + "/job-1"
		statementTime = time.Second
	)

	jobRef := map[string]any{"projectId": project, "jobId": "job-1"}
	cases := []struct {
		name        string
		submission  response
		wantResults bool
		readPages   bool
	}{
		{
			name:       "submission",
			submission: response{status: http.StatusBadRequest, body: tableUpdateRateLimitError()},
		},
		{
			name: "waiting for cleanup",
			submission: response{
				status: http.StatusOK,
				body:   map[string]any{"jobComplete": false, "jobReference": jobRef},
			},
			wantResults: true,
		},
		{
			name: "fetching next page",
			submission: response{
				status: http.StatusOK,
				body: map[string]any{
					"jobComplete":  true,
					"jobReference": jobRef,
					"schema":       tableSchema([]string{"c1"}),
					"rows":         tableRows([][]string{{"page1"}}),
					"pageToken":    "page-2",
					"totalRows":    "2",
				},
			},
			wantResults: true,
			readPages:   true,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			server := newBQServer()
			server.setHandler(func(r *http.Request) response {
				if r.Method == http.MethodPost {
					return test.submission
				}
				// Google's client retries this response while waiting or paging.
				return response{
					status: http.StatusServiceUnavailable,
					body:   googleapiErrorBody(http.StatusServiceUnavailable, "backendError", "try again"),
				}
			})
			server.start()
			defer server.Close()

			maxRetryDuration := statementTime
			connector := NewConnectorWithRetry(project, &RetryConfig{MaxRetryDuration: &maxRetryDuration},
				option.WithEndpoint(server.URL), option.WithoutAuthentication(), option.WithHTTPClient(server.httpClient()))
			db := sql.OpenDB(connector)
			defer db.Close()
			db.SetMaxOpenConns(1)

			// The parent deadline only bounds a regression and must still be live.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			if test.readPages {
				rows, err := db.QueryContext(ctx, "SELECT c1")
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next())
				var value string
				require.NoError(t, rows.Scan(&value))
				require.Equal(t, "page1", value)
				require.False(t, rows.Next())
				require.ErrorIs(t, rows.Err(), context.DeadlineExceeded)
			} else {
				_, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS test_table")
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}

			require.NoError(t, ctx.Err())
			requests := server.snapshot()
			require.Contains(t, requests, requestLog{method: http.MethodPost, path: queryPath})
			if test.wantResults {
				expected := requestLog{method: http.MethodGet, path: resultPath}
				if test.readPages {
					expected.pageToken = "page-2"
				}
				require.Contains(t, requests, expected)
			}

			server.setHandler(func(*http.Request) response {
				return response{
					status: http.StatusOK,
					body: map[string]any{
						"jobComplete":  true,
						"jobReference": jobRef,
						"schema":       tableSchema([]string{"c1"}),
						"rows":         tableRows([][]string{{"healthy"}}),
						"totalRows":    "1",
					},
				}
			})
			var value string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT c1").Scan(&value))
			require.Equal(t, "healthy", value)
		})
	}
}
