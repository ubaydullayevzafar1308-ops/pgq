package pgq_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ubaydullayevzafar1308-ops/pgq"
)

func startWorker(t *testing.T, w *pgq.Worker) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
}

func fastBackoff(int) time.Duration { return 10 * time.Millisecond }

func TestRetryWithBackoff(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	id, err := client.Enqueue(ctx, pgq.Job{Kind: "fail"})
	require.NoError(t, err)

	w := pgq.NewWorker(pool, pgq.Config{PollInterval: 20 * time.Millisecond})
	w.Register("fail", func(ctx context.Context, j *pgq.JobContext) error {
		return fmt.Errorf("boom")
	})
	startWorker(t, w)

	var status string
	var attempt int
	var runAt, now time.Time
	var lastError *string
	require.Eventually(t, func() bool {
		err := pool.QueryRow(ctx, "SELECT status, attempt, run_at, now(), last_error FROM pgq_jobs WHERE id = $1", id).
			Scan(&status, &attempt, &runAt, &now, &lastError)
		require.NoError(t, err)
		return status == "pending" && attempt >= 1
	}, 3*time.Second, 20*time.Millisecond)

	require.Equal(t, 1, attempt)
	require.True(t, runAt.After(now), "run_at should be pushed into the future")
	require.NotNil(t, lastError)
	require.Contains(t, *lastError, "boom")
}

func TestDeadLetter(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	id, err := client.Enqueue(ctx, pgq.Job{Kind: "fail", MaxAttempts: 2})
	require.NoError(t, err)

	w := pgq.NewWorker(pool, pgq.Config{PollInterval: 20 * time.Millisecond, Backoff: fastBackoff})
	w.Register("fail", func(ctx context.Context, j *pgq.JobContext) error {
		return fmt.Errorf("boom")
	})
	startWorker(t, w)

	var status string
	var attempt int
	require.Eventually(t, func() bool {
		require.NoError(t, pool.QueryRow(ctx, "SELECT status, attempt FROM pgq_jobs WHERE id = $1", id).Scan(&status, &attempt))
		return status == "dead"
	}, 3*time.Second, 20*time.Millisecond)
	require.Equal(t, 2, attempt)

	time.Sleep(100 * time.Millisecond)
	require.NoError(t, pool.QueryRow(ctx, "SELECT status, attempt FROM pgq_jobs WHERE id = $1", id).Scan(&status, &attempt))
	require.Equal(t, "dead", status)
	require.Equal(t, 2, attempt)
}

func TestErrCancel(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	id, err := client.Enqueue(ctx, pgq.Job{Kind: "invalid"})
	require.NoError(t, err)

	w := pgq.NewWorker(pool, pgq.Config{PollInterval: 20 * time.Millisecond})
	w.Register("invalid", func(ctx context.Context, j *pgq.JobContext) error {
		return fmt.Errorf("bad payload: %w", pgq.ErrCancel)
	})
	startWorker(t, w)

	var status string
	var attempt int
	require.Eventually(t, func() bool {
		require.NoError(t, pool.QueryRow(ctx, "SELECT status, attempt FROM pgq_jobs WHERE id = $1", id).Scan(&status, &attempt))
		return status == "dead"
	}, 2*time.Second, 20*time.Millisecond)
	require.Equal(t, 1, attempt)
}

func TestDelayedRun(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	var ran int32
	_, err := client.Enqueue(ctx, pgq.Job{Kind: "delayed", RunAt: time.Now().Add(300 * time.Millisecond)})
	require.NoError(t, err)

	w := pgq.NewWorker(pool, pgq.Config{PollInterval: 20 * time.Millisecond})
	w.Register("delayed", func(ctx context.Context, j *pgq.JobContext) error {
		atomic.AddInt32(&ran, 1)
		return nil
	})
	startWorker(t, w)

	time.Sleep(150 * time.Millisecond)
	require.EqualValues(t, 0, atomic.LoadInt32(&ran), "job should not run before RunAt")

	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&ran) == 1
	}, 2*time.Second, 20*time.Millisecond)
}

func TestRescueStuck(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	id, err := client.Enqueue(ctx, pgq.Job{Kind: "rescued"})
	require.NoError(t, err)

	_, err = pool.Exec(ctx,
		`UPDATE pgq_jobs SET status = 'running', attempt = 1, locked_at = now() - interval '1 hour', locked_by = 'dead-worker' WHERE id = $1`,
		id)
	require.NoError(t, err)

	var ran int32
	w := pgq.NewWorker(pool, pgq.Config{
		PollInterval: 20 * time.Millisecond,
		RescueAfter:  100 * time.Millisecond,
	})
	w.Register("rescued", func(ctx context.Context, j *pgq.JobContext) error {
		atomic.AddInt32(&ran, 1)
		return nil
	})
	startWorker(t, w)

	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&ran) == 1
	}, 2*time.Second, 20*time.Millisecond)
}

func TestPanicRecovers(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	_, err := client.Enqueue(ctx, pgq.Job{Kind: "flaky"})
	require.NoError(t, err)

	var attempts int32
	w := pgq.NewWorker(pool, pgq.Config{PollInterval: 20 * time.Millisecond, Backoff: fastBackoff})
	w.Register("flaky", func(ctx context.Context, j *pgq.JobContext) error {
		if atomic.AddInt32(&attempts, 1) == 1 {
			panic("boom")
		}
		return nil
	})
	startWorker(t, w)

	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&attempts) == 2
	}, 2*time.Second, 20*time.Millisecond)
}

func TestJobTimeout(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	id, err := client.Enqueue(ctx, pgq.Job{Kind: "slow"})
	require.NoError(t, err)

	w := pgq.NewWorker(pool, pgq.Config{
		PollInterval: 20 * time.Millisecond,
		JobTimeout:   100 * time.Millisecond,
		Backoff:      fastBackoff,
	})
	w.Register("slow", func(ctx context.Context, j *pgq.JobContext) error {
		select {
		case <-time.After(time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	startWorker(t, w)

	var status string
	var attempt int
	require.Eventually(t, func() bool {
		require.NoError(t, pool.QueryRow(ctx, "SELECT status, attempt FROM pgq_jobs WHERE id = $1", id).Scan(&status, &attempt))
		return status == "pending" && attempt >= 1
	}, 2*time.Second, 20*time.Millisecond)
}

func TestGracefulShutdown(t *testing.T) {
	pool := setupDB(t)
	ctx := context.Background()
	client := pgq.NewClient(pool)

	id, err := client.Enqueue(ctx, pgq.Job{Kind: "slow"})
	require.NoError(t, err)

	started := make(chan struct{})
	w := pgq.NewWorker(pool, pgq.Config{PollInterval: 20 * time.Millisecond, JobTimeout: time.Second})
	w.Register("slow", func(ctx context.Context, j *pgq.JobContext) error {
		close(started)
		time.Sleep(200 * time.Millisecond)
		return nil
	})

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("job never started")
	}

	shutdownStart := time.Now()
	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after shutdown")
	}
	require.GreaterOrEqual(t, time.Since(shutdownStart), 150*time.Millisecond,
		"Run should wait for the in-flight job instead of cutting it off")

	var status string
	require.NoError(t, pool.QueryRow(ctx, "SELECT status FROM pgq_jobs WHERE id = $1", id).Scan(&status))
	require.Equal(t, "succeeded", status, "the started job should finish and be recorded, not left running")
}
