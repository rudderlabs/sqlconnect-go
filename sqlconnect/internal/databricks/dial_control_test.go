package databricks_test

import (
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	_ "github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/databricks"
)

func TestDialControlRefusesDialedIP(t *testing.T) {
	denied := errors.New("denied")
	var (
		mu   sync.Mutex
		seen []string
	)
	db, err := sqlconnect.NewDB("databricks",
		[]byte(`{"host":"192.0.2.10","port":443,"path":"/sql/1.0/warehouses/x","token":"t","retryAttempts":1}`),
		sqlconnect.WithDialControl(func(_, address string, _ syscall.RawConn) error {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, address)
			return denied
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.ErrorIs(t, db.PingContext(ctx), denied)
	mu.Lock()
	defer mu.Unlock()
	require.Contains(t, seen, "192.0.2.10:443")
}
