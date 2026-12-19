package postgres

import (
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestConnectionTimeoutParameters(t *testing.T) {
	cfg := Config{Host: "localhost", SSLMode: "require"}
	original, err := url.Parse(cfg.ConnectionString())
	require.NoError(t, err)
	require.Equal(t, url.Values{"sslmode": {"require"}}, original.Query())
	bounded, err := url.Parse(cfg.connectionString(3 * time.Second))
	require.NoError(t, err)
	require.Equal(t, url.Values{"sslmode": {"require"}, "connect_timeout": {"3"}}, bounded.Query())
}

func TestConnectTimeoutValidation(t *testing.T) {
	for _, d := range []time.Duration{-time.Second, time.Millisecond} {
		_, err := newDB(nil, d)
		require.ErrorContains(t, err, "connect timeout")
	}
}

func TestTimeoutBoundary(t *testing.T) {
	require.NoError(t, validateTimeout("lock_timeout", maxTimeout))
	require.Error(t, validateTimeout("statement_timeout", maxTimeout+time.Millisecond))
}
