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
	defaultMaxAttempts    = 6
)

// RetryOptions configures the application-level retry behavior for BigQuery
// operations. MaxAttempts includes the first try. A zero MaxAttempts leaves
// the retry limit to the supplied context.
type RetryOptions struct {
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Multiplier     float64
	MaxAttempts    int
	Jitter         bool
	RetryableFunc  func(error) bool
}

// DefaultRetryOptions uses exponential backoff and permits five retries after
// the initial attempt.
func DefaultRetryOptions() RetryOptions {
	return RetryOptions{
		InitialBackoff: DefaultInitialBackoff,
		MaxBackoff:     DefaultMaxBackoff,
		Multiplier:     DefaultMultiplier,
		MaxAttempts:    defaultMaxAttempts,
		Jitter:         true,
		RetryableFunc:  IsBigQueryRateLimitError,
	}
}

// ExecuteWithRetry runs fn until success, a non-retryable error, the attempt
// limit, or cancellation. If the context ends during backoff, the result
// wraps both the context error and the last retryable error.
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
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return fmt.Errorf("%w (last error: %w)", err, lastErr)
			}
			return err
		}
		err := fn()
		if err == nil || !opts.RetryableFunc(err) || (opts.MaxAttempts > 0 && attempt >= opts.MaxAttempts) {
			return err
		}
		lastErr = err

		sleepDuration := backoff
		if opts.Jitter {
			sleepDuration = jittered(backoff)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), lastErr)
		case <-time.After(sleepDuration):
		}

		next := min(time.Duration(float64(backoff)*opts.Multiplier), opts.MaxBackoff)
		backoff = next
	}
}

func jittered(backoff time.Duration) time.Duration {
	// Random value between 50% and 100% of backoff.
	return time.Duration(float64(backoff) * (0.5 + rand.Float64()*0.5))
}
