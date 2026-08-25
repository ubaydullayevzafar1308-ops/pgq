package pgq_test

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/ubaydullayevzafar1308-ops/pgq"
)

func setupDB(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set, skipping integration test")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	require.NoError(t, pgq.Migrate(ctx, pool))
	_, err = pool.Exec(ctx, "TRUNCATE pgq_jobs")
	require.NoError(t, err)

	return pool
}

func TestEnqueueTx(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	_, err = client.EnqueueTx(ctx, tx, pgq.Job{Kind: "send_receipt"})
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))

	var count int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM pgq_jobs").Scan(&count))
	require.Equal(t, 0, count)

	tx, err = pool.Begin(ctx)
	require.NoError(t, err)
	id, err := client.EnqueueTx(ctx, tx, pgq.Job{Kind: "send_receipt"})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM pgq_jobs WHERE id = $1", id).Scan(&count))
	require.Equal(t, 1, count)
}

func TestEnqueueDuplicate(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	id1, err := client.Enqueue(ctx, pgq.Job{Kind: "send_receipt", UniqueKey: "order-1"})
	require.NoError(t, err)

	id2, err := client.Enqueue(ctx, pgq.Job{Kind: "send_receipt", UniqueKey: "order-1"})
	require.ErrorIs(t, err, pgq.ErrDuplicate)
	require.Equal(t, id1, id2)

	var count int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM pgq_jobs").Scan(&count))
	require.Equal(t, 1, count)
}
