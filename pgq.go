// Package pgq is a background job queue backed by PostgreSQL.
//
// Jobs are enqueued in the same transaction as the business data that
// produced them, so a job is never created without its data or the other
// way around. A Worker then picks jobs up with SELECT ... FOR UPDATE SKIP
// LOCKED and runs them concurrently.
package pgq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrDuplicate is returned by Enqueue and EnqueueTx when a job with the
// same UniqueKey already exists as pending or running. The returned id
// is the id of that existing job, not a new one.
var ErrDuplicate = errors.New("pgq: job already exists for unique key")

// Job describes a unit of work to enqueue.
type Job struct {
	// Queue is the name of the queue the job belongs to. Empty means "default".
	Queue string
	// Kind identifies the handler that should run this job. Required.
	Kind string
	// Payload is marshaled to JSON and passed to the handler.
	Payload any
	// RunAt is the earliest time the job may run. Zero means now.
	RunAt time.Time
	// MaxAttempts caps how many times the job is retried before it moves to
	// the dead letter state. Zero means 5.
	MaxAttempts int
	// UniqueKey, if set, prevents another pending or running job with the
	// same key from being created.
	UniqueKey string
}

// querier is satisfied by both *pgxpool.Pool and pgx.Tx, so Enqueue and
// EnqueueTx can share the same insert logic.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Client enqueues jobs onto the queue.
type Client struct {
	pool *pgxpool.Pool
}

// NewClient creates a Client backed by pool.
func NewClient(pool *pgxpool.Pool) *Client {
	return &Client{pool: pool}
}

// Enqueue adds a job to the queue.
func (c *Client) Enqueue(ctx context.Context, j Job) (int64, error) {
	return enqueue(ctx, c.pool, j)
}

// EnqueueTx adds a job to the queue as part of tx. The job only becomes
// visible if tx is committed, which is what makes it safe to enqueue in the
// same transaction as the business data that triggered it.
func (c *Client) EnqueueTx(ctx context.Context, tx pgx.Tx, j Job) (int64, error) {
	return enqueue(ctx, tx, j)
}

const enqueueSQL = `
INSERT INTO pgq_jobs (queue, kind, payload, run_at, max_attempts, unique_key)
VALUES ($1, $2, $3, $4, COALESCE(NULLIF($5, 0), 5), NULLIF($6, ''))
ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL AND status IN ('pending', 'running')
DO NOTHING
RETURNING id`

const existingJobIDSQL = `
SELECT id FROM pgq_jobs
WHERE unique_key = $1 AND status IN ('pending', 'running')`

func enqueue(ctx context.Context, q querier, j Job) (int64, error) {
	queue := j.Queue
	if queue == "" {
		queue = "default"
	}
	runAt := j.RunAt
	if runAt.IsZero() {
		runAt = time.Now()
	}
	payload, err := json.Marshal(j.Payload)
	if err != nil {
		return 0, fmt.Errorf("marshal payload: %w", err)
	}

	var id int64
	err = q.QueryRow(ctx, enqueueSQL, queue, j.Kind, payload, runAt, j.MaxAttempts, j.UniqueKey).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("enqueue job: %w", err)
	}

	// ON CONFLICT DO NOTHING hit the partial unique index and returned no
	// row, so the job already exists: look up its id and report it
	err = q.QueryRow(ctx, existingJobIDSQL, j.UniqueKey).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("find existing job: %w", err)
	}
	return id, ErrDuplicate
}
