package driver

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

func TestBigQueryRetrySyncQuery(t *testing.T) {
	server := newBQServer()
	server.setHandler(func(r *http.Request) response {
		return response{
			status: http.StatusOK,
			body: map[string]any{
				"jobComplete":  true,
				"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
				"schema":       tableSchema([]string{"c1"}),
				"rows":         tableRows([][]string{{"hello"}}),
				"totalRows":    "1",
			},
		}
	})
	server.start()
	defer server.Close()

	maxDur := 30 * time.Second
	connector := NewConnectorWithRetry("test-project", &RetryConfig{MaxRetryDuration: &maxDur},
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	rows, err := db.QueryContext(context.Background(), "SELECT c1")
	require.NoError(t, err)
	defer rows.Close()

	require.True(t, rows.Next())
	var c1 string
	require.NoError(t, rows.Scan(&c1))
	require.Equal(t, "hello", c1)
	require.False(t, rows.Next())
	require.NoError(t, rows.Err())
}

func TestBigQueryRetryTwoPageIteration(t *testing.T) {
	server := newBQServer()
	server.setHandler(func(r *http.Request) response {
		switch r.Method {
		case http.MethodPost:
			return response{
				status: http.StatusOK,
				body: map[string]any{
					"jobComplete":  true,
					"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
					"schema":       tableSchema([]string{"c1"}),
					"rows":         tableRows([][]string{{"page1"}}),
					"pageToken":    "token-2",
					"totalRows":    "2",
				},
			}
		case http.MethodGet:
			require.Equal(t, "/projects/test-project/queries/job-1", r.URL.Path)
			require.Equal(t, "token-2", r.URL.Query().Get("pageToken"))
			return response{
				status: http.StatusOK,
				body: map[string]any{
					"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
					"schema":       tableSchema([]string{"c1"}),
					"rows":         tableRows([][]string{{"page2"}}),
					"totalRows":    "2",
				},
			}
		}
		return response{status: http.StatusNotFound, body: map[string]any{}}
	})
	server.start()
	defer server.Close()

	maxDur := 30 * time.Second
	connector := NewConnectorWithRetry("test-project", &RetryConfig{MaxRetryDuration: &maxDur},
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	rows, err := db.QueryContext(context.Background(), "SELECT c1")
	require.NoError(t, err)
	defer rows.Close()

	var values []string
	for rows.Next() {
		var c1 string
		require.NoError(t, rows.Scan(&c1))
		values = append(values, c1)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"page1", "page2"}, values)

	snapshot := server.snapshot()
	require.Len(t, snapshot, 2, "expected sync query + one page fetch")
	require.Equal(t, "/projects/test-project/queries", snapshot[0].path)
	require.Equal(t, "/projects/test-project/queries/job-1", snapshot[1].path)
}

func TestBigQueryRetryTableUpdateWithTimeout(t *testing.T) {
	server := newBQServer()
	attempts := 0
	server.setHandler(func(r *http.Request) response {
		attempts++
		if attempts < 3 {
			return response{status: http.StatusBadRequest, body: tableUpdateRateLimitError()}
		}
		return response{
			status: http.StatusOK,
			body: map[string]any{
				"jobComplete":  true,
				"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
				"schema":       tableSchema([]string{"c1"}),
				"rows":         tableRows([][]string{{"hello"}}),
				"totalRows":    "1",
			},
		}
	})
	server.start()
	defer server.Close()

	maxDur := 30 * time.Second
	connector := NewConnectorWithRetry("test-project", &RetryConfig{MaxRetryDuration: &maxDur},
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	rows, err := db.QueryContext(context.Background(), "SELECT c1")
	require.NoError(t, err)
	defer rows.Close()

	require.True(t, rows.Next())
	var c1 string
	require.NoError(t, rows.Scan(&c1))
	require.Equal(t, "hello", c1)
	require.NoError(t, rows.Err())

	snapshot := server.snapshot()
	require.Len(t, snapshot, 3, "expected 3 query submissions: 2 retries + 1 success")
	for _, r := range snapshot {
		require.Equal(t, "/projects/test-project/queries", r.path)
	}
}

func TestBigQueryRetryResultWaiting(t *testing.T) {
	server := newBQServer()
	attempts := 0
	server.setHandler(func(r *http.Request) response {
		switch r.Method {
		case http.MethodPost:
			// First submission succeeds but job is not complete.
			return response{
				status: http.StatusOK,
				body: map[string]any{
					"jobComplete":  false,
					"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
				},
			}
		case http.MethodGet:
			attempts++
			if attempts < 3 {
				return response{status: http.StatusBadRequest, body: tableUpdateRateLimitError()}
			}
			return response{
				status: http.StatusOK,
				body: map[string]any{
					"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
					"jobComplete":  true,
					"schema":       tableSchema([]string{"c1"}),
					"rows":         tableRows([][]string{{"hello"}}),
					"totalRows":    "1",
				},
			}
		}
		return response{status: http.StatusNotFound, body: map[string]any{}}
	})
	server.start()
	defer server.Close()

	maxDur := 30 * time.Second
	connector := NewConnectorWithRetry("test-project", &RetryConfig{MaxRetryDuration: &maxDur},
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	rows, err := db.QueryContext(context.Background(), "SELECT c1")
	require.NoError(t, err)
	defer rows.Close()

	require.True(t, rows.Next())
	var c1 string
	require.NoError(t, rows.Scan(&c1))
	require.Equal(t, "hello", c1)
	require.NoError(t, rows.Err())

	snapshot := server.snapshot()
	var posts, gets int
	for _, req := range snapshot {
		switch req.method {
		case http.MethodPost:
			posts++
		case http.MethodGet:
			gets++
		}
	}
	require.GreaterOrEqual(t, posts, 1, "query is resubmitted when result waiting fails")
	require.GreaterOrEqual(t, gets, 3, "result waiting retries retryable errors")
}

func TestBigQueryRetryTableUpdateWithoutTimeout(t *testing.T) {
	server := newBQServer()
	attempts := 0
	server.setHandler(func(r *http.Request) response {
		attempts++
		if attempts < 3 {
			return response{status: http.StatusBadRequest, body: tableUpdateRateLimitError()}
		}
		return response{
			status: http.StatusOK,
			body: map[string]any{
				"jobComplete":  true,
				"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
				"schema":       tableSchema([]string{"c1"}),
				"rows":         tableRows([][]string{{"hello"}}),
				"totalRows":    "1",
			},
		}
	})
	server.start()
	defer server.Close()

	// No maxRetryDuration: retries are still active, bounded only by ctx.
	connector := NewConnector("test-project",
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	ctx := t.Context()

	rows, err := db.QueryContext(ctx, "SELECT c1")
	require.NoError(t, err)
	defer rows.Close()

	require.True(t, rows.Next())
	var c1 string
	require.NoError(t, rows.Scan(&c1))
	require.Equal(t, "hello", c1)
	require.NoError(t, rows.Err())

	snapshot := server.snapshot()
	require.Len(t, snapshot, 3, "expected 3 query submissions without a configured timeout")
}

func TestBigQueryRetryNonRetryableError(t *testing.T) {
	server := newBQServer()
	server.setHandler(func(r *http.Request) response {
		return response{
			status: http.StatusBadRequest,
			body:   googleapiErrorBody(400, ReasonInvalidQuery, "Syntax error: Expected end of input but got keyword SELECT"),
		}
	})
	server.start()
	defer server.Close()

	maxDur := 30 * time.Second
	connector := NewConnectorWithRetry("test-project", &RetryConfig{MaxRetryDuration: &maxDur},
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	rows, err := db.QueryContext(context.Background(), "SELECT bad syntax")
	if err == nil {
		// QueryContext was expected to fail; if it did not, drain and report
		// the rows so the failure is a clear assertion rather than a leak.
		defer rows.Close()
		for rows.Next() {
		}
		require.Fail(t, "expected QueryContext to fail on a non-retryable error", "rows.Err: %v", rows.Err())
	}
	require.Error(t, err)

	var gErr *googleapi.Error
	require.True(t, errors.As(err, &gErr))
	require.Equal(t, 400, gErr.Code)

	snapshot := server.snapshot()
	require.Len(t, snapshot, 1, "non-retryable errors must not be retried")
}

func TestBigQueryRetryCancellationNotMasked(t *testing.T) {
	server := newBQServer()
	server.setHandler(func(r *http.Request) response {
		return response{status: http.StatusBadRequest, body: tableUpdateRateLimitError()}
	})
	server.start()
	defer server.Close()

	maxDur := 30 * time.Second
	connector := NewConnectorWithRetry("test-project", &RetryConfig{MaxRetryDuration: &maxDur},
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel after a short delay to interrupt the retry backoff.
	time.AfterFunc(100*time.Millisecond, cancel)

	rows, err := db.QueryContext(ctx, "SELECT c1")
	if err == nil {
		// QueryContext was expected to fail; if it did not, drain and report
		// the rows so the failure is a clear assertion rather than a leak.
		defer rows.Close()
		for rows.Next() {
		}
		require.Fail(t, "expected QueryContext to fail on cancellation", "rows.Err: %v", rows.Err())
	}
	require.Error(t, err)
	require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got %v", err)
}

func TestBigQueryRetryContextBoundsPaging(t *testing.T) {
	server := newBQServer()
	server.setHandler(func(r *http.Request) response {
		switch r.Method {
		case http.MethodPost:
			return response{
				status: http.StatusOK,
				body: map[string]any{
					"jobComplete":  true,
					"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
					"schema":       tableSchema([]string{"c1"}),
					"rows":         tableRows([][]string{{"page1"}}),
					"pageToken":    "token-2",
					"totalRows":    "2",
				},
			}
		case http.MethodGet:
			// This page fetch should never be reached because the statement
			// context is cancelled before paging.
			return response{
				status: http.StatusOK,
				body: map[string]any{
					"jobReference": map[string]any{"jobId": "job-1", "projectId": "test-project"},
					"schema":       tableSchema([]string{"c1"}),
					"rows":         tableRows([][]string{{"page2"}}),
					"totalRows":    "2",
				},
			}
		}
		return response{status: http.StatusNotFound, body: map[string]any{}}
	})
	server.start()
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	maxDur := 30 * time.Second
	connector := NewConnectorWithRetry("test-project", &RetryConfig{MaxRetryDuration: &maxDur},
		option.WithEndpoint(server.URL),
		option.WithoutAuthentication(),
		option.WithHTTPClient(server.httpClient()),
	)
	db := sql.OpenDB(connector)
	defer db.Close()

	rows, err := db.QueryContext(ctx, "SELECT c1")
	require.NoError(t, err)
	defer rows.Close()

	require.True(t, rows.Next())
	var c1 string
	require.NoError(t, rows.Scan(&c1))
	require.Equal(t, "page1", c1)

	// Cancel the statement context before fetching the next page.
	cancel()

	require.False(t, rows.Next())
	require.Error(t, rows.Err())
	require.True(t, errors.Is(rows.Err(), context.Canceled), "paging must observe statement context cancellation, got %v", rows.Err())

	// The page fetch should not have happened.
	snapshot := server.snapshot()
	require.Len(t, snapshot, 1, "page fetch must not occur after cancellation")
}

func TestBigQueryNoForkDependency(t *testing.T) {
	// Verify that the public BigQuery package is used and the rudderlabs fork
	// (which exposes WithMaxRetries) is not referenced.
	_, currentFile, _, ok := runtime.Caller(0)
	require.True(t, ok, "failed to locate current test file")
	moduleRoot := currentFile
	for range 5 { // driver -> bigquery -> internal -> sqlconnect -> sqlconnect-go -> repo root
		moduleRoot = filepath.Dir(moduleRoot)
	}

	goMod, err := os.ReadFile(filepath.Join(moduleRoot, "go.mod"))
	require.NoError(t, err)
	require.NotContains(t, string(goMod), "rudderlabs/google-cloud-go", "go.mod must not reference the fork")

	driverFiles, err := filepath.Glob("*.go")
	require.NoError(t, err)
	for _, f := range driverFiles {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		require.NoError(t, err)
		require.NotContains(t, string(src), "WithMaxRetries", "driver must not call WithMaxRetries")
	}
}
