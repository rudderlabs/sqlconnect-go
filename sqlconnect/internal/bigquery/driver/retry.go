package driver

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

// Default retry parameters, aligned with google-cloud-go/bigquery defaults.
const (
	DefaultInitialBackoff = 1 * time.Second
	DefaultMaxBackoff     = 32 * time.Second
	DefaultMultiplier     = 2.0
)

// RetryOptions configures the application-level retry behavior for BigQuery
// operations.  The retry loop is bounded by the supplied context, which carries
// the configured maxRetryDuration (or a shorter caller deadline).
type RetryOptions struct {
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Multiplier     float64
	Jitter         bool
	RetryableFunc  func(error) bool
}

// DefaultRetryOptions returns retry options that retry table-update rate limit
// errors using exponential backoff.
func DefaultRetryOptions() RetryOptions {
	return RetryOptions{
		InitialBackoff: DefaultInitialBackoff,
		MaxBackoff:     DefaultMaxBackoff,
		Multiplier:     DefaultMultiplier,
		Jitter:         true,
		RetryableFunc:  IsBigQueryRateLimitError,
	}
}

// ExecuteWithRetry runs fn until it succeeds, returns a non-retryable error, or
// ctx is done.  It does not mask cancellation: context errors are returned as
// ctx.Err().
func ExecuteWithRetry(ctx context.Context, opts RetryOptions, fn func() error) error {
	if opts.InitialBackoff <= 0 {
		opts.InitialBackoff = DefaultInitialBackoff
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = DefaultMaxBackoff
	}
	if opts.Multiplier <= 0 {
		opts.Multiplier = DefaultMultiplier
	}
	if opts.RetryableFunc == nil {
		opts.RetryableFunc = IsBigQueryRateLimitError
	}

	var lastErr error
	backoff := opts.InitialBackoff
	for {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return fmt.Errorf("%w (last error: %v)", err, lastErr)
			}
			return err
		}
		err := fn()
		if err == nil {
			return nil
		}
		lastErr = err
		if !opts.RetryableFunc(err) {
			return err
		}

		sleepDuration := backoff
		if opts.Jitter {
			sleepDuration = jittered(backoff)
		}
		select {
		case <-ctx.Done():
			if lastErr != nil {
				return fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
			}
			return ctx.Err()
		case <-time.After(sleepDuration):
		}

		next := time.Duration(float64(backoff) * opts.Multiplier)
		if next > opts.MaxBackoff {
			next = opts.MaxBackoff
		}
		backoff = next
	}
}

func jittered(backoff time.Duration) time.Duration {
	// Random value between 50% and 100% of backoff.
	return time.Duration(float64(backoff) * (0.5 + rand.Float64()*0.5))
}
