package bigquery

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ProjectID       string `json:"project"`
	CredentialsJSON string `json:"credentials"`

	UseLegacyMappings bool `json:"useLegacyMappings"`

	// MaxRetryDuration sets a deadline for each statement, including submission,
	// retries, waiting for the job, and reading results. The deadline stops the
	// client from waiting. The BigQuery job may still finish. Accepts Go
	// durations ("10m", "30s") or legacy whole seconds ("30"). If omitted or
	// zero, the caller's context controls the statement deadline and the driver
	// caps retry attempts.
	MaxRetryDuration *string `json:"maxRetryDuration,omitempty"`

	// maxRetryDuration holds the parsed MaxRetryDuration after Parse.
	maxRetryDuration *time.Duration
}

// Parse parses the given JSON into the config
func (c *Config) Parse(configJSON json.RawMessage) error {
	c.MaxRetryDuration = nil
	c.maxRetryDuration = nil
	if err := json.Unmarshal(configJSON, c); err != nil {
		return err
	}
	if c.MaxRetryDuration != nil {
		d, err := parseMaxRetryDuration(*c.MaxRetryDuration)
		if err != nil {
			return fmt.Errorf("invalid maxRetryDuration: %w", err)
		}
		if d > 0 {
			c.maxRetryDuration = &d
		}
	}
	if err := validateServiceAccountJSON([]byte(c.CredentialsJSON)); err != nil {
		return fmt.Errorf("validating bigquery credentials: %w", err)
	}
	return nil
}

// getMaxRetryDuration returns the statement deadline duration, or nil when none is configured.
// It is populated by Parse; direct Config construction leaves it nil.
func (c *Config) getMaxRetryDuration() *time.Duration {
	return c.maxRetryDuration
}

// parseMaxRetryDuration accepts non-negative Go durations and legacy whole seconds.
func parseMaxRetryDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("maxRetryDuration must not be empty")
	}
	// Unit-bearing Go duration, e.g. "10m" or "30s".
	if d, err := time.ParseDuration(s); err == nil {
		if d < 0 {
			return 0, fmt.Errorf("maxRetryDuration must be non-negative, got %v", d)
		}
		return d, nil
	}
	// Legacy whole seconds forwarded by the Sources integration.
	if secs, err := strconv.ParseInt(s, 10, 64); err == nil {
		if secs < 0 {
			return 0, fmt.Errorf("maxRetryDuration must be a non-negative number of seconds, got %d", secs)
		}
		// Parse with an explicit unit so an overflow is rejected by the
		// standard library instead of silently wrapping.
		d, err := time.ParseDuration(fmt.Sprintf("%ds", secs))
		if err != nil {
			return 0, fmt.Errorf("maxRetryDuration %q is too large: %w", s, err)
		}
		return d, nil
	}
	return 0, fmt.Errorf("maxRetryDuration %q is not a valid duration, expected a Go duration (e.g. \"10m\", \"30s\") or a non-negative whole number of seconds", s)
}
