package postgres_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/ory/dockertest/v3"
	"github.com/stretchr/testify/require"

	pgresource "github.com/rudderlabs/rudder-go-kit/testhelper/docker/resource/postgres"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/postgres"
)

func TestPostgresTimeouts(t *testing.T) {
	pool, err := dockertest.NewPool("")
	require.NoError(t, err)
	pg, err := pgresource.Setup(pool, t)
	require.NoError(t, err)
	port, err := strconv.Atoi(pg.Port)
	require.NoError(t, err)
	config, err := json.Marshal(postgres.Config{Host: pg.Host, Port: port, DBName: pg.Database, User: pg.User, Password: pg.Password, SkipHostValidation: true})
	require.NoError(t, err)
	db, err := sqlconnect.NewDB("postgres", config, sqlconnect.WithPostgresTimeouts(sqlconnect.PostgresTimeouts{
		Connect: 3 * time.Second, Lock: 100 * time.Millisecond, Statement: time.Second,
	}))
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err = db.ExecContext(ctx, "CREATE TABLE unload (id integer)")
	require.NoError(t, err)
	tx, err := pg.DB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	_, err = tx.ExecContext(ctx, "LOCK TABLE unload IN ACCESS SHARE MODE")
	require.NoError(t, err)
	db.SetMaxIdleConns(0)
	for range 2 {
		err = db.DropTable(ctx, sqlconnect.NewRelationRef("unload", sqlconnect.WithSchema("public")))
		var pgErr *pq.Error
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "55P03", string(pgErr.Code))
	}
	_, err = db.ExecContext(ctx, "SELECT pg_sleep(5)")
	var pgErr *pq.Error
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "57014", string(pgErr.Code))
	require.NoError(t, ctx.Err())
}
