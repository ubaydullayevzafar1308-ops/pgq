package pgq_test

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/ubaydullayevzafar1308-ops/pgq"
)

func TestNoDoubleProcessing(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	const jobCount = 200
	const workerCount = 8

	counts := make(map[int64]*int32, jobCount)
	for i := 0; i < jobCount; i++ {
		id, err := client.Enqueue(ctx, pgq.Job{Kind: "count"})
		require.NoError(t, err)
		var c int32
		counts[id] = &c
	}

	var total int32
	handler := func(ctx context.Context, j *pgq.JobContext) error {
		atomic.AddInt32(counts[j.ID], 1)
		atomic.AddInt32(&total, 1)
		return nil
	}

	workers := make([]*pgq.Worker, workerCount)
	for i := range workers {
		w := pgq.NewWorker(pool, pgq.Config{Concurrency: 4, PollInterval: 10 * time.Millisecond})
		w.Register("count", handler)
		workers[i] = w
	}

	runCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(w *pgq.Worker) {
			defer wg.Done()
			require.NoError(t, w.Run(runCtx))
		}(w)
	}

	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&total) >= jobCount
	}, 20*time.Second, 50*time.Millisecond)

	cancel()
	wg.Wait()

	for id, c := range counts {
		require.EqualValues(t, 1, atomic.LoadInt32(c), "job %d ran %d times, want exactly once", id, atomic.LoadInt32(c))
	}
}

// BenchmarkThroughput measures how many no-op jobs a single worker pool can
// drain per second.
func BenchmarkThroughput(b *testing.B) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		b.Skip("TEST_DATABASE_URL not set, skipping integration benchmark")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(b, err)
	defer pool.Close()
	require.NoError(b, pgq.Migrate(ctx, pool))
	_, err = pool.Exec(ctx, "TRUNCATE pgq_jobs")
	require.NoError(b, err)

	client := pgq.NewClient(pool)
	for i := 0; i < b.N; i++ {
		_, err := client.Enqueue(ctx, pgq.Job{Kind: "noop"})
		require.NoError(b, err)
	}

	var done int32
	w := pgq.NewWorker(pool, pgq.Config{Concurrency: 20, PollInterval: 5 * time.Millisecond})
	w.Register("noop", func(ctx context.Context, j *pgq.JobContext) error {
		atomic.AddInt32(&done, 1)
		return nil
	})

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)

	b.ResetTimer()
	go func() { runDone <- w.Run(runCtx) }()

	for atomic.LoadInt32(&done) < int32(b.N) {
		time.Sleep(time.Millisecond)
	}
	b.StopTimer()

	cancel()
	<-runDone
}
