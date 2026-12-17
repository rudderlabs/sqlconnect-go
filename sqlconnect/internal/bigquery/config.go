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

	// MaxRetryDuration limits total time spent retrying retryable BigQuery
	// errors such as table-update rate limits. The deadline is opt-in: when
	// omitted, retries are still performed but are bounded only by the caller's
	// context. Accepts Go durations ("10m", "30s") or legacy positive whole
	// seconds ("30").
	MaxRetryDuration *string `json:"maxRetryDuration,omitempty"`

	// maxRetryDuration holds the parsed MaxRetryDuration after Parse.
	maxRetryDuration *time.Duration
}

// Parse parses the given JSON into the config
func (c *Config) Parse(configJSON json.RawMessage) error {
	if err := json.Unmarshal(configJSON, c); err != nil {
		return err
	}
	if c.MaxRetryDuration != nil {
		d, err := parseMaxRetryDuration(*c.MaxRetryDuration)
		if err != nil {
			return fmt.Errorf("invalid maxRetryDuration: %w", err)
		}
		c.maxRetryDuration = &d
	}
	if err := validateServiceAccountJSON([]byte(c.CredentialsJSON)); err != nil {
		return fmt.Errorf("validating bigquery credentials: %w", err)
	}
	return nil
}

// maxRetryDuration returns the parsed retry duration, or nil when none is configured.
// It is populated by Parse; direct Config construction leaves it nil.
func (c *Config) getMaxRetryDuration() *time.Duration {
	return c.maxRetryDuration
}

// parseMaxRetryDuration accepts Go durations and legacy positive whole seconds.
func parseMaxRetryDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("maxRetryDuration must not be empty")
	}
	// Unit-bearing Go duration, e.g. "10m" or "30s".
	if d, err := time.ParseDuration(s); err == nil {
		if d <= 0 {
			return 0, fmt.Errorf("maxRetryDuration must be positive, got %v", d)
		}
		return d, nil
	}
	// Legacy positive whole seconds forwarded by the Sources integration.
	if secs, err := strconv.ParseInt(s, 10, 64); err == nil {
		if secs <= 0 {
			return 0, fmt.Errorf("maxRetryDuration must be a positive number of seconds, got %d", secs)
		}
		// Parse with an explicit unit so an overflow is rejected by the
		// standard library instead of silently wrapping.
		d, err := time.ParseDuration(fmt.Sprintf("%ds", secs))
		if err != nil {
			return 0, fmt.Errorf("maxRetryDuration %q is too large: %w", s, err)
		}
		return d, nil
	}
	return 0, fmt.Errorf("maxRetryDuration %q is not a valid duration; expected a positive Go duration (e.g. \"10m\", \"30s\") or a positive number of seconds", s)
}
