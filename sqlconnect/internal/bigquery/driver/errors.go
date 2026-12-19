package driver

import (
	"errors"
	"net/http"
	"strings"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
)

// BigQuery error reasons (from google-cloud-go/bigquery/bigquery.go). These are
// the machine-readable reason codes returned in googleapi.ErrorItem.Reason.
const (
	ReasonRateLimitExceeded    = "rateLimitExceeded"
	ReasonInvalidQuery         = "invalidQuery"
	ReasonJobRateLimitExceeded = "jobRateLimitExceeded"
)

// IsBigQueryRateLimitError reports whether BigQuery identified a transient
// rate limit in an API response or a job status.
func IsBigQueryRateLimitError(err error) bool {
	if apiErr, ok := errors.AsType[*googleapi.Error](err); ok {
		if len(apiErr.Errors) == 0 {
			return false
		}
		// The first reason is also the one the BigQuery SDK uses for retries.
		item := apiErr.Errors[0]
		switch apiErr.Code {
		case http.StatusForbidden, http.StatusTooManyRequests:
			return isTransientRateLimit(item.Reason)
		case http.StatusBadRequest:
			return item.Reason == ReasonInvalidQuery && isTableUpdateRateLimit(item.Message)
		}
		return false
	}
	if jobErr, ok := errors.AsType[*bigquery.Error](err); ok {
		return isTransientRateLimit(jobErr.Reason) ||
			(jobErr.Reason == ReasonInvalidQuery && isTableUpdateRateLimit(jobErr.Message))
	}
	return false
}

func isTransientRateLimit(reason string) bool {
	return reason == ReasonRateLimitExceeded || reason == ReasonJobRateLimitExceeded
}

func isTableUpdateRateLimit(message string) bool {
	message = strings.ToLower(strings.TrimSpace(message))
	message = strings.TrimSpace(strings.TrimPrefix(message, "exceeded rate limits:"))
	return strings.HasPrefix(message, "too many table update operations") ||
		strings.HasPrefix(message, "too many dml statements")
}
