# goqueue

A durable background job queue for Go, backed by Postgres. No Redis, no extra
broker: if you already run Postgres, you already have a job queue.

- **Exactly-once claiming** across any number of worker processes, using `SELECT … FOR UPDATE SKIP LOCKED`
- **Retries** with exponential backoff and jitter, then a **dead-letter** state
- **Priorities**, **delayed jobs**, and **cron schedules** (safe to run on several nodes)
- **Idempotency keys** so the same job is never enqueued twice
- **Transactional enqueue**: enqueue inside your own DB transaction (outbox pattern)
- **Crash recovery**: heartbeats plus a rescuer that requeues jobs from dead workers
- **Graceful shutdown** that finishes in-flight jobs, then releases the rest
- **LISTEN/NOTIFY** wake-ups, so idle workers pick up new jobs in milliseconds, not on the next poll
- **Prometheus metrics**, a **JSON admin API** and a **Next.js dashboard**

![dashboard](docs/dashboard.png)

## Benchmarks

Measured with `make bench` on a MacBook (Apple Silicon), Postgres 17 in Docker,
4 workers × 16 concurrency, no-op handler:

| | |
|---|---|
| Enqueue 20,000 jobs (COPY) | ~113 ms (~177k jobs/s) |
| Process 20,000 jobs | ~1.35 s (**~14.9k jobs/s**) |
| Process 5,000 jobs with 10 ms of work each (4 × 25) | ~0.81 s (~6.1k jobs/s) |

Your numbers will differ; run `make bench` to measure on your own machine.

## Quick start

```bash
make db      # Postgres on localhost:55432
make test    # unit + integration tests, with the race detector
make run     # API + dashboard + demo traffic on http://localhost:8080
```

Or everything in Docker: `docker compose up --build`.

## Usage

```go
pool, _ := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
_ = goqueue.Migrate(ctx, pool)
client := goqueue.NewClient(pool)

// Enqueue
client.Enqueue(ctx, "email.send", map[string]string{"to": "a@example.com"},
    goqueue.WithQueue("emails"),
    goqueue.WithPriority(10),
    goqueue.WithDelay(time.Minute),
    goqueue.WithMaxAttempts(5),
    goqueue.WithIdempotencyKey("welcome-email:user-42"),
)

// Enqueue atomically with your own write
tx, _ := pool.Begin(ctx)
tx.Exec(ctx, `INSERT INTO users ...`)
client.EnqueueTx(ctx, tx, "welcome.email", payload)
tx.Commit(ctx) // the job exists only if the user does

// Work
w := goqueue.NewWorker(client, goqueue.WorkerConfig{Queue: "emails", Concurrency: 20})
w.Register("email.send", func(ctx context.Context, job *goqueue.Job) error {
    var p struct{ To string }
    if err := job.Decode(&p); err != nil {
        return goqueue.Permanent(err) // bad payload: dead-letter now, never retry
    }
    return sendEmail(ctx, p.To) // error: retried with backoff
})
w.Run(ctx) // blocks; cancel ctx for graceful shutdown

// Cron (run on as many nodes as you like; each tick enqueues exactly one job)
s := goqueue.NewScheduler(client, nil)
s.Add("nightly-report", "0 2 * * *", "report.build", nil)
go s.Run(ctx)
```

## Architecture

```mermaid
flowchart LR
    P[Producers<br/>Enqueue / EnqueueTx] -->|INSERT + pg_notify| DB[(Postgres<br/>goqueue_jobs)]
    S[Scheduler<br/>cron + idempotency key] -->|INSERT ON CONFLICT DO NOTHING| DB
    DB -->|NOTIFY| W1[Worker A]
    DB -->|NOTIFY| W2[Worker B]
    W1 -->|claim: FOR UPDATE SKIP LOCKED| DB
    W2 -->|claim: FOR UPDATE SKIP LOCKED| DB
    W1 -->|heartbeat, complete / retry / dead| DB
    API[goqueued<br/>admin API + /metrics] --> DB
    D[Next.js dashboard] --> API
```

### Job lifecycle

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue
    pending --> running: claimed by a worker (attempts+1)
    running --> completed: handler returns nil
    running --> pending: error, attempts left (run_at = now + backoff)
    running --> dead: Permanent error or out of attempts
    running --> pending: lock expired (worker crashed) / forced shutdown
    dead --> pending: admin retry
```

## Design decisions

**Why Postgres and not Redis?** One less system to run, and jobs get the same
durability and backups as the rest of your data. Most importantly, a job can be
enqueued in the same transaction as the write that caused it. With a separate
broker you need an outbox table to get that guarantee; here it is free.

**Claiming without double-processing.** Workers claim with:

```sql
WITH next AS MATERIALIZED (
  SELECT id FROM goqueue_jobs
  WHERE queue = $1 AND status = 'pending' AND run_at <= now()
  ORDER BY priority DESC, run_at, id
  LIMIT $3
  FOR UPDATE SKIP LOCKED)
UPDATE goqueue_jobs j SET status = 'running', locked_by = $2, attempts = attempts + 1 ...
FROM next WHERE j.id = next.id
```

`SKIP LOCKED` makes concurrent workers step over rows another transaction has
locked instead of waiting on them, so workers never block each other and never
get the same row. `MATERIALIZED` makes sure the locking subquery runs exactly
once. `TestNoDoubleProcessingAcrossWorkers` runs 2,000 jobs through 5 workers
and checks every job ran exactly once.

**Crashed workers.** A worker that dies holds its jobs in `running` forever
unless something notices. Each running job gets a heartbeat (`locked_at` is
refreshed every `LockTimeout/3`), and a rescuer moves jobs with no heartbeat
for `LockTimeout` back to `pending`. Every state change checks
`locked_by = <this worker>`, so if a slow worker comes back after its job was
rescued, its late result is thrown away instead of overwriting the new run.

**At-least-once, not exactly-once execution.** If a worker crashes after the
handler's side effect but before writing `completed`, the job runs again.
Handlers should be idempotent; the idempotency key on enqueue and the
`Permanent` error help.

**Indexes.** The claim query uses a partial index on `status = 'pending'`, so
it stays fast even with millions of completed rows. `PruneCompleted` deletes old
completed jobs.

**Cron on many nodes.** Each tick is enqueued with the key
`cron:<name>:<tick unix time>`. Every node computes the same tick, so the
unique index lets exactly one insert win: high availability with no leader
election.

## Admin API

| Method | Path | |
|---|---|---|
| GET | `/api/stats` | per-queue counts and last-minute throughput |
| GET | `/api/jobs?queue=&status=&kind=&limit=&offset=` | list jobs |
| POST | `/api/jobs` | enqueue `{kind, queue, payload, priority, delay_seconds, max_attempts, idempotency_key}` |
| GET | `/api/jobs/{id}` | one job |
| POST | `/api/jobs/{id}/retry` | move a dead job back to pending |
| DELETE | `/api/jobs/{id}` | delete a job that is not running |
| GET | `/metrics` | Prometheus |
| GET | `/healthz` | health |

## Tests

`make test` runs 26 tests against a real Postgres, each in its own schema, with
`-race`. They cover claim order, delays, idempotency under concurrent enqueue,
transactional enqueue and rollback, retries and dead-lettering, panics, timeouts,
graceful and forced shutdown, crash rescue and stale-result rejection, heartbeats,
cron de-duplication, and the HTTP API.

## Layout

```
client.go         enqueue, batch enqueue (COPY), transactional enqueue
worker.go         claim loop, heartbeats, rescuer, LISTEN/NOTIFY, state transitions
scheduler.go      cron
admin_queries.go  stats, list, retry, delete, prune
metrics.go        Prometheus collectors
admin/            JSON HTTP API
cmd/goqueued/     server: API + metrics + dashboard (+ demo traffic)
cmd/bench/        benchmark
dashboard/        Next.js dashboard (static export)
```
