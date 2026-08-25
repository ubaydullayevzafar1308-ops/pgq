# pgq

A background job queue for Go, backed by a single PostgreSQL table — no Redis, no broker.

[![ci](https://github.com/ubaydullayevzafar1308-ops/pgq/actions/workflows/ci.yml/badge.svg)](https://github.com/ubaydullayevzafar1308-ops/pgq/actions/workflows/ci.yml)

## Why Postgres

The queue lives in the same database as your business data. That gives you one real advantage over Redis or Kafka: you can enqueue a job in the same transaction as the data that produced it.

```go
tx, _ := pool.Begin(ctx)
createOrder(ctx, tx, order)                       // business data
client.EnqueueTx(ctx, tx, pgq.Job{Kind: "send_receipt", Payload: order})
tx.Commit(ctx)                                     // both the order and the job, or neither
```

There's no window where the order exists but the job never got queued, or the other way around. It's a transactional outbox, for free.

## Install

```
go get github.com/ubaydullayevzafar1308-ops/pgq
```

## Quickstart

```go
pool, _ := pgxpool.New(ctx, dsn)
pgq.Migrate(ctx, pool)

client := pgq.NewClient(pool)
client.Enqueue(ctx, pgq.Job{Kind: "send_receipt", Payload: order})

worker := pgq.NewWorker(pool, pgq.Config{})
worker.Register("send_receipt", func(ctx context.Context, j *pgq.JobContext) error {
    var order Order
    j.Unmarshal(&order)
    return sendReceipt(order)
})
worker.Run(ctx) // blocks until ctx is canceled
```

See `example/` for a runnable version.

## How it works

A worker fetches jobs with one query:

```sql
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
RETURNING id, kind, payload, attempt, max_attempts;
```

`SKIP LOCKED` means a competing worker doesn't wait for a locked row to free up — it just skips it and takes the next one. Ten workers can pull from the same queue at once and never grab the same job twice. A worker never fetches more jobs than it has free goroutine slots for, so it doesn't lock work it can't get to yet while other workers sit idle.

## Guarantees

**At-least-once.** If a worker dies after finishing a job but before recording the result, the job stays `running` until the rescue sweep returns it to `pending` and someone runs it again. This means **handlers must be idempotent**. pgq does not attempt exactly-once delivery — that would need a distributed transaction with whatever system the handler talks to, which is out of scope for a library like this.

## Configuration

| Field | Default | Meaning |
|---|---|---|
| `Queue` | `"default"` | Queue this worker consumes from |
| `Concurrency` | `5` | Jobs running at once |
| `PollInterval` | `1s` | How often to check for new jobs |
| `JobTimeout` | `5m` | Max time a single handler may run |
| `MaxAttempts` | `5` | Default retry limit |
| `RescueAfter` | `15m` | How long a job may stay locked before it's considered abandoned |
| `Backoff` | exponential + jitter | Delay before retrying a failed job |
| `Logger` | `slog.Default()` | Where diagnostics go |
| `UseNotify` | `false` | Wake up on `LISTEN/NOTIFY` instead of waiting for the next poll |

## Retries and dead-letter

A failed handler retries with exponential backoff and jitter (`base=1s`, `max=1h`, up to 20% jitter), up to `MaxAttempts` times. After that, the job moves to `dead` and stays in the table with its `last_error` for inspection — it does not get deleted or retried again. Returning an error wrapped in `pgq.ErrCancel` skips retries entirely and sends the job straight to `dead`, for cases where the payload itself is invalid and trying again won't help.

`LISTEN/NOTIFY` (`UseNotify: true`) is a shortcut, not a guarantee: an insert trigger notifies workers so they don't wait for the next poll tick, but if the notification is lost (e.g. a dropped connection), the next poll picks up the job anyway. Losing it costs latency, not correctness.

## Benchmarks

`BenchmarkThroughput`, one worker at `Concurrency: 20`, against a local `postgres:16` container, Apple M4:

```
BenchmarkThroughput-10    2000    255399 ns/op   (~3900 jobs/sec)
```

Not a rigorous number — one machine, one run, no load beyond a single worker. Take it as a rough order of magnitude, not a guarantee.

## Non-goals

- Exactly-once delivery
- Job priorities
- Millions of jobs per second — use Kafka for that
- Workflows or dependencies between jobs

## Limitations

- The queue shares load with your main database. At tens of thousands of jobs per second you'll be bottlenecked on Postgres itself.
- The rescue sweep compares `locked_at` against a cutoff timestamp computed in Go, rather than a `now() - $1::interval` expression in SQL — same result, simpler parameter binding.

## License

MIT
