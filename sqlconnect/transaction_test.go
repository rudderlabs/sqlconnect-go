package sqlconnect

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTransactionOptions(t *testing.T) {
	var opts txOptions
	WithStatementTimeout(time.Minute)(&opts)
	WithLockTimeout(time.Second)(&opts)
	WithLockTimeout(2 * time.Second)(&opts)
	require.Equal(t, 2*time.Second, opts.lock)
	require.Equal(t, time.Minute, opts.statement)
	require.ErrorIs(t, InTransaction(t.Context(), nil, func(Tx) error { return nil }), ErrNotSupported)
}
