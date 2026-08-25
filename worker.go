package pgq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Config configures a Worker. Zero values fall back to sensible defaults.
type Config struct {
	// Queue is the queue this worker consumes from. Empty means "default".
	Queue string
	// Concurrency is how many jobs run at once. Zero means 5.
	Concurrency int
	// PollInterval is how often the worker checks for new jobs. Zero means 1s.
	PollInterval time.Duration
	// JobTimeout bounds how long a single handler may run. Zero means 5m.
	JobTimeout time.Duration
	// MaxAttempts is the default retry limit for jobs that don't set their
	// own. Zero means 5.
	MaxAttempts int
	// RescueAfter is how long a job may stay locked before it's considered
	// abandoned by a dead worker and returned to pending. Zero means 15m.
	RescueAfter time.Duration
	// Backoff computes the delay before retrying a failed job. Nil means the
	// default exponential backoff with jitter.
	Backoff func(attempt int) time.Duration
	// Logger receives worker diagnostics. Nil means slog.Default().
	Logger *slog.Logger
	// UseNotify enables LISTEN/NOTIFY on top of polling, so new jobs are
	// picked up right away instead of waiting for the next poll.
	UseNotify bool
}

// Worker fetches jobs from a queue and runs them against registered handlers.
type Worker struct {
	pool *pgxpool.Pool
	cfg  Config
	id   string

	handlers map[string]Handler
}

// NewWorker creates a Worker backed by pool.
func NewWorker(pool *pgxpool.Pool, cfg Config) *Worker {
	if cfg.Queue == "" {
		cfg.Queue = "default"
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 5
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 5 * time.Minute
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.RescueAfter <= 0 {
		cfg.RescueAfter = 15 * time.Minute
	}
	if cfg.Backoff == nil {
		cfg.Backoff = defaultBackoff
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Worker{
		pool:     pool,
		cfg:      cfg,
		id:       workerID(),
		handlers: make(map[string]Handler),
	}
}

// workerID identifies this worker process in locked_by, for debugging stuck jobs.
func workerID() string {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

// Register associates a handler with a job kind. Call it before Run.
func (w *Worker) Register(kind string, h Handler) {
	w.handlers[kind] = h
}

// Run fetches and executes jobs until ctx is canceled. It blocks until all
// in-flight jobs finish, then returns nil.
func (w *Worker) Run(ctx context.Context) error {
	sem := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup

	pollTicker := time.NewTicker(w.cfg.PollInterval)
	defer pollTicker.Stop()

	rescueTicker := time.NewTicker(w.cfg.RescueAfter / 2)
	defer rescueTicker.Stop()

	var wake chan struct{}
	if w.cfg.UseNotify {
		wake = make(chan struct{}, 1)
		go w.notifyLoop(ctx, wake)
	}

	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return nil
		case <-pollTicker.C:
			w.dispatch(ctx, sem, &wg)
		case <-wake:
			w.dispatch(ctx, sem, &wg)
		case <-rescueTicker.C:
			if err := w.rescueStuck(ctx); err != nil {
				w.cfg.Logger.Error("rescue stuck jobs", "error", err)
			}
		}
	}
}

// dispatch fetches as many jobs as there are free slots in sem and hands
// each one to its own goroutine. It never fetches more than that, otherwise
// a worker could lock jobs it has no room to run while others sit idle.
func (w *Worker) dispatch(ctx context.Context, sem chan struct{}, wg *sync.WaitGroup) {
	free := cap(sem) - len(sem)
	if free <= 0 {
		return
	}

	jobs, err := w.fetch(ctx, free)
	if err != nil {
		w.cfg.Logger.Error("fetch jobs", "error", err)
		return
	}

	for _, j := range jobs {
		sem <- struct{}{}
		wg.Add(1)
		go func(j fetchedJob) {
			defer wg.Done()
			defer func() { <-sem }()
			w.runJob(ctx, j)
		}(j)
	}
}

type fetchedJob struct {
	id          int64
	kind        string
	payload     []byte
	attempt     int
	maxAttempts int
}

const fetchSQL = `
UPDATE pgq_jobs
SET status = 'running',
    attempt = attempt + 1,
    locked_at = now(),
    locked_by = $1,
    updated_at = now()
WHERE id IN (
    SELECT id FROM pgq_jobs
    WHERE queue = $2 AND status = 'pending' AND run_at <= now()
    ORDER BY run_at, id
    FOR UPDATE SKIP LOCKED
    LIMIT $3
)
RETURNING id, kind, payload, attempt, max_attempts`

func (w *Worker) fetch(ctx context.Context, limit int) ([]fetchedJob, error) {
	rows, err := w.pool.Query(ctx, fetchSQL, w.id, w.cfg.Queue, limit)
	if err != nil {
		return nil, fmt.Errorf("fetch jobs: %w", err)
	}
	defer rows.Close()

	var jobs []fetchedJob
	for rows.Next() {
		var j fetchedJob
		if err := rows.Scan(&j.id, &j.kind, &j.payload, &j.attempt, &j.maxAttempts); err != nil {
			return nil, fmt.Errorf("scan job: %w", err)
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (w *Worker) runJob(ctx context.Context, j fetchedJob) {
	// detached from ctx: once a job has started, Run's shutdown should wait
	// for it to finish and record its result rather than cut it off, so
	// canceling ctx must not cancel the handler or the write that follows it
	runCtx := context.WithoutCancel(ctx)

	h, ok := w.handlers[j.kind]
	if !ok {
		w.markFailed(runCtx, j, fmt.Errorf("no handler registered for kind %q", j.kind))
		return
	}

	jobCtx, cancel := context.WithTimeout(runCtx, w.cfg.JobTimeout)
	defer cancel()

	if err := runHandler(jobCtx, h, &JobContext{
		ID:          j.id,
		Kind:        j.kind,
		Attempt:     j.attempt,
		MaxAttempts: j.maxAttempts,
		payload:     j.payload,
	}); err != nil {
		w.markFailed(runCtx, j, err)
		return
	}
	w.markSucceeded(runCtx, j)
}

// runHandler recovers from a handler panic and reports it as an error, so a
// bug in one job can't take the whole worker down with it.
func runHandler(ctx context.Context, h Handler, jc *JobContext) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("job panicked: %v", r)
		}
	}()
	return h(ctx, jc)
}

const markSucceededSQL = `
UPDATE pgq_jobs
SET status = 'succeeded', updated_at = now(), finished_at = now()
WHERE id = $1`

func (w *Worker) markSucceeded(ctx context.Context, j fetchedJob) {
	if _, err := w.pool.Exec(ctx, markSucceededSQL, j.id); err != nil {
		w.cfg.Logger.Error("mark job succeeded", "id", j.id, "error", err)
	}
}

func (w *Worker) markFailed(ctx context.Context, j fetchedJob, jobErr error) {
	if errors.Is(jobErr, ErrCancel) || j.attempt >= j.maxAttempts {
		w.markDead(ctx, j, jobErr)
		return
	}
	w.markRetry(ctx, j, jobErr)
}

const markRetrySQL = `
UPDATE pgq_jobs
SET status = 'pending', run_at = $2, updated_at = now(), last_error = $3
WHERE id = $1`

func (w *Worker) markRetry(ctx context.Context, j fetchedJob, jobErr error) {
	runAt := time.Now().Add(w.cfg.Backoff(j.attempt))
	if _, err := w.pool.Exec(ctx, markRetrySQL, j.id, runAt, jobErr.Error()); err != nil {
		w.cfg.Logger.Error("mark job retry", "id", j.id, "error", err)
	}
}

const markDeadSQL = `
UPDATE pgq_jobs
SET status = 'dead', updated_at = now(), finished_at = now(), last_error = $2
WHERE id = $1`

func (w *Worker) markDead(ctx context.Context, j fetchedJob, jobErr error) {
	if _, err := w.pool.Exec(ctx, markDeadSQL, j.id, jobErr.Error()); err != nil {
		w.cfg.Logger.Error("mark job dead", "id", j.id, "error", err)
	}
}
