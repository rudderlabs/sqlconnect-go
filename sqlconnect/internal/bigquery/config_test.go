package bigquery

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseMaxRetryDuration(t *testing.T) {
	t.Run("unit-bearing duration", func(t *testing.T) {
		d, err := parseMaxRetryDuration("10m")
		require.NoError(t, err)
		require.Equal(t, 10*time.Minute, d)
	})

	t.Run("legacy whole seconds", func(t *testing.T) {
		d, err := parseMaxRetryDuration("30")
		require.NoError(t, err)
		require.Equal(t, 30*time.Second, d)
	})

	t.Run("omitted is nil", func(t *testing.T) {
		var c Config
		require.NoError(t, c.Parse(mustJSON(t, map[string]any{"project": "p", "credentials": "{}"})))
		require.Nil(t, c.getMaxRetryDuration())
	})

	t.Run("invalid string rejected", func(t *testing.T) {
		var c Config
		err := c.Parse(mustJSON(t, map[string]any{"project": "p", "credentials": "{}", "maxRetryDuration": "not-a-duration"}))
		require.Error(t, err)
		require.Contains(t, err.Error(), "invalid maxRetryDuration")
	})

	t.Run("nonpositive duration rejected", func(t *testing.T) {
		var c Config
		err := c.Parse(mustJSON(t, map[string]any{"project": "p", "credentials": "{}", "maxRetryDuration": "-5s"}))
		require.Error(t, err)
	})

	t.Run("negative whole seconds rejected", func(t *testing.T) {
		var c Config
		err := c.Parse(mustJSON(t, map[string]any{"project": "p", "credentials": "{}", "maxRetryDuration": "-1"}))
		require.Error(t, err)
	})

	for _, v := range []string{"0", "0s"} {
		t.Run("zero disables the statement deadline: "+v, func(t *testing.T) {
			var c Config
			require.NoError(t, c.Parse(mustJSON(t, map[string]any{"project": "p", "credentials": "{}", "maxRetryDuration": "30"})))
			require.NotNil(t, c.getMaxRetryDuration())
			require.NoError(t, c.Parse(mustJSON(t, map[string]any{"project": "p", "credentials": "{}", "maxRetryDuration": v})))
			require.Nil(t, c.getMaxRetryDuration())
		})
	}

	t.Run("overflow whole seconds rejected", func(t *testing.T) {
		var c Config
		err := c.Parse(mustJSON(t, map[string]any{"project": "p", "credentials": "{}", "maxRetryDuration": formatInt64(math.MaxInt64)}))
		require.Error(t, err)
	})
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

func formatInt64(n int64) string {
	return fmt.Sprintf("%d", n)
}
