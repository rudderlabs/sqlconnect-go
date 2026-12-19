package postgres

import (
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
)

func TestConnectionTimeoutParameters(t *testing.T) {
	cfg := Config{Host: "localhost", SSLMode: "require"}
	original, err := url.Parse(cfg.ConnectionString())
	require.NoError(t, err)
	require.Equal(t, url.Values{"sslmode": {"require"}}, original.Query())
	bounded, err := url.Parse(cfg.connectionString(sqlconnect.PostgresTimeouts{Connect: 3 * time.Second, Lock: 1500 * time.Millisecond, Statement: 2 * time.Hour}))
	require.NoError(t, err)
	require.Equal(t, url.Values{"sslmode": {"require"}, "connect_timeout": {"3"}, "lock_timeout": {"1500"}, "statement_timeout": {"7200000"}}, bounded.Query())
}
