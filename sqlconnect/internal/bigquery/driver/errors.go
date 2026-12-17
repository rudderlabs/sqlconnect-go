package driver

import (
	"errors"
	"strings"

	"google.golang.org/api/googleapi"
)

// BigQuery error reasons (from google-cloud-go/bigquery/bigquery.go). These are
// the machine-readable reason codes returned in googleapi.ErrorItem.Reason.
const (
	ReasonRateLimitExceeded    = "rateLimitExceeded"
	ReasonQuotaExceeded        = "quotaExceeded"
	ReasonInvalidQuery         = "invalidQuery"
	ReasonJobRateLimitExceeded = "jobRateLimitExceeded"
)

// rateLimitPatterns contains message patterns that indicate rate limit errors
// even when the reason code is "invalidQuery". BigQuery reports table metadata
// rate limits as HTTP 400 + invalidQuery rather than HTTP 429 +
// rateLimitExceeded, so the message must also be inspected.
var rateLimitPatterns = []string{
	"too many table update operations",
	"too many dml statements",
	"exceeded rate limits",
	"quota exceeded",
	"rate limit exceeded",
}

// IsBigQueryRateLimitError reports whether err is a BigQuery rate limit error
// that should be retried. It uses typed googleapi.Error fields where available
// and falls back to message patterns only for errors that are not googleapi
// errors (e.g. wrapped errors from a test double).
func IsBigQueryRateLimitError(err error) bool {
	if err == nil {
		return false
	}

	gErr, ok := errors.AsType[*googleapi.Error](err)
	if !ok {
		// Not a googleapi.Error: last-resort message check for wrapped errors.
		return containsRateLimitPattern(err.Error())
	}

	// Standard rate limit responses.
	if gErr.Code == 403 || gErr.Code == 429 {
		for _, item := range gErr.Errors {
			if item.Reason == ReasonRateLimitExceeded ||
				item.Reason == ReasonQuotaExceeded ||
				item.Reason == ReasonJobRateLimitExceeded {
				return true
			}
		}
		if gErr.Code == 429 {
			return true
		}
	}

	// BigQuery's HTTP 400 rate limit quirk: table metadata rate limits.
	if gErr.Code == 400 {
		for _, item := range gErr.Errors {
			if item.Reason == ReasonInvalidQuery && containsRateLimitPattern(item.Message) {
				return true
			}
		}
		if containsRateLimitPattern(gErr.Message) {
			return true
		}
	}

	return false
}

func containsRateLimitPattern(msg string) bool {
	msgLower := strings.ToLower(msg)
	for _, pattern := range rateLimitPatterns {
		if strings.Contains(msgLower, pattern) {
			return true
		}
	}
	return false
}
