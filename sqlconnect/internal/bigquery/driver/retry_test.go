package driver

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
)

func TestIsBigQueryRateLimitError(t *testing.T) {
	tableUpdate := googleapi.ErrorItem{Reason: ReasonInvalidQuery, Message: "Exceeded rate limits: too many table update operations for this table"}
	quotaExceeded := googleapi.ErrorItem{Reason: "quotaExceeded", Message: "Your project exceeded its daily quota"}
	rateLimit := googleapi.ErrorItem{Reason: ReasonRateLimitExceeded, Message: "Rate limit exceeded"}
	apiError := func(code int, items ...googleapi.ErrorItem) *googleapi.Error {
		return &googleapi.Error{Code: code, Errors: items}
	}
	for _, tc := range []struct {
		name        string
		err         error
		shouldRetry bool
	}{
		{"table updates", apiError(http.StatusBadRequest, tableUpdate), true},
		{"typed job error", &bigquery.Error{Reason: ReasonInvalidQuery, Message: "Too many DML statements outstanding against table"}, true},
		{"transient rate limit", apiError(http.StatusTooManyRequests, rateLimit), true},
		{"daily quota", apiError(http.StatusForbidden, quotaExceeded, rateLimit), false},
		{"unclassified 429", &googleapi.Error{Code: http.StatusTooManyRequests, Message: "Quota exceeded"}, false},
		{"top-level message with wrong reason", &googleapi.Error{Code: http.StatusBadRequest, Message: tableUpdate.Message, Errors: []googleapi.ErrorItem{{Reason: "invalid"}}}, false},
		{"user text in query error", &googleapi.Error{Code: http.StatusBadRequest, Errors: []googleapi.ErrorItem{{Reason: ReasonInvalidQuery, Message: `Invalid identifier "too many table update operations"`}}}, false},
		{"untyped message", errors.New(tableUpdate.Message), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.shouldRetry, IsBigQueryRateLimitError(tc.err))
		})
	}
}

func TestStatementRetryAttemptLimit(t *testing.T) {
	rateLimit := &googleapi.Error{Code: http.StatusForbidden, Errors: []googleapi.ErrorItem{{Reason: ReasonRateLimitExceeded}}}
	for _, tc := range []struct {
		name        string
		retryConfig *RetryConfig
	}{
		{name: "default"},
		{name: "configured timeout", retryConfig: &RetryConfig{MaxRetryDuration: new(2 * time.Minute)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				connection := &bigQueryConnection{retryConfig: tc.retryConfig}
				statement := &bigQueryStatement{connection: connection}
				ctx, cancel := connection.statementContext(t.Context())
				defer cancel()

				var attempts int
				err := statement.executeWithRetry(ctx, func() error {
					attempts++
					if attempts > defaultMaxAttempts {
						return nil
					}
					return rateLimit
				})
				if tc.retryConfig == nil {
					require.ErrorIs(t, err, rateLimit)
					require.Equal(t, defaultMaxAttempts, attempts)
				} else {
					require.NoError(t, err)
					require.Equal(t, defaultMaxAttempts+1, attempts)
				}
			})
		})
	}
}

func TestExecuteWithRetryCancellationPreservesBigQueryError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	rateLimit := &googleapi.Error{Code: http.StatusForbidden, Errors: []googleapi.ErrorItem{{Reason: ReasonRateLimitExceeded}}}

	err := ExecuteWithRetry(ctx, DefaultRetryOptions(), func() error {
		cancel()
		return rateLimit
	})
	require.ErrorIs(t, err, context.Canceled)
	var apiErr *googleapi.Error
	require.ErrorAs(t, err, &apiErr)
	require.Same(t, rateLimit, apiErr)
}
