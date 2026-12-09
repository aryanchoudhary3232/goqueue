package goqueue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// notifyChannel is the Postgres LISTEN/NOTIFY channel used to wake idle
// workers as soon as a job is enqueued. The payload is the queue name.
const notifyChannel = "goqueue_jobs"

const jobColumns = `id, queue, kind, payload, status, priority, attempts, max_attempts,
	run_at, locked_by, locked_at, last_error, idempotency_key, created_at, updated_at, completed_at`

// DBTX is satisfied by *pgxpool.Pool, *pgx.Conn and pgx.Tx. It lets callers
// enqueue a job inside their own transaction, so the job is only visible if
// the business write commits (the transactional outbox pattern).
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Client enqueues jobs and runs admin queries. It is safe for concurrent use.
type Client struct {
	pool    *pgxpool.Pool
	metrics *Metrics
}

// ClientOption configures a Client.
type ClientOption func(*Client)

// WithClientMetrics records enqueue counts in m.
func WithClientMetrics(m *Metrics) ClientOption {
	return func(c *Client) { c.metrics = m }
}

// NewClient returns a Client backed by pool. Call Migrate once before use.
func NewClient(pool *pgxpool.Pool, opts ...ClientOption) *Client {
	c := &Client{pool: pool}
	for _, o := range opts {
		o(c)
	}
	return c
}

// Pool returns the underlying connection pool.
func (c *Client) Pool() *pgxpool.Pool { return c.pool }

type enqueueOptions struct {
	queue          string
	priority       int
	runAt          time.Time
	maxAttempts    int
	idempotencyKey string
}

// EnqueueOption configures a single enqueue call.
type EnqueueOption func(*enqueueOptions)

// WithQueue sets the queue name (default "default").
func WithQueue(q string) EnqueueOption { return func(o *enqueueOptions) { o.queue = q } }

// WithPriority sets the priority. Higher runs first; the default is 0.
func WithPriority(p int) EnqueueOption { return func(o *enqueueOptions) { o.priority = p } }

// WithDelay schedules the job to run no earlier than d from now.
func WithDelay(d time.Duration) EnqueueOption {
	return func(o *enqueueOptions) { o.runAt = time.Now().Add(d) }
}

// WithRunAt schedules the job to run no earlier than t.
func WithRunAt(t time.Time) EnqueueOption { return func(o *enqueueOptions) { o.runAt = t } }

// WithMaxAttempts sets how many times the job may run before it is dead-lettered (default 5).
func WithMaxAttempts(n int) EnqueueOption { return func(o *enqueueOptions) { o.maxAttempts = n } }

// WithIdempotencyKey makes the enqueue a no-op if a job with the same key
// already exists, whatever its status.
func WithIdempotencyKey(k string) EnqueueOption {
	return func(o *enqueueOptions) { o.idempotencyKey = k }
}

func buildEnqueueOptions(opts []EnqueueOption) (enqueueOptions, error) {
	o := enqueueOptions{queue: DefaultQueue, maxAttempts: 5}
	for _, fn := range opts {
		fn(&o)
	}
	if strings.TrimSpace(o.queue) == "" {
		return o, errors.New("goqueue: queue name must not be empty")
	}
	if o.maxAttempts < 1 {
		return o, errors.New("goqueue: max attempts must be at least 1")
	}
	return o, nil
}

func marshalPayload(payload any) ([]byte, error) {
	switch p := payload.(type) {
	case nil:
		return []byte("{}"), nil
	case json.RawMessage:
		if !json.Valid(p) {
			return nil, errors.New("goqueue: payload is not valid JSON")
		}
		return p, nil
	case []byte:
		if !json.Valid(p) {
			return nil, errors.New("goqueue: payload is not valid JSON")
		}
		return p, nil
	default:
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("goqueue: marshal payload: %w", err)
		}
		return b, nil
	}
}

// EnqueueResult is the outcome of an enqueue.
type EnqueueResult struct {
	Job *Job
	// Duplicate is true when an idempotency key matched an existing job;
	// Job is then that existing job and nothing new was inserted.
	Duplicate bool
}

// Enqueue inserts a job. payload is marshalled to JSON unless it is already
// []byte or json.RawMessage.
func (c *Client) Enqueue(ctx context.Context, kind string, payload any, opts ...EnqueueOption) (*EnqueueResult, error) {
	return c.EnqueueTx(ctx, c.pool, kind, payload, opts...)
}

// EnqueueTx inserts a job using db, which may be a transaction. When db is a
// transaction the job, and the wake-up notification, only take effect on commit.
func (c *Client) EnqueueTx(ctx context.Context, db DBTX, kind string, payload any, opts ...EnqueueOption) (*EnqueueResult, error) {
	if strings.TrimSpace(kind) == "" {
		return nil, errors.New("goqueue: job kind must not be empty")
	}
	o, err := buildEnqueueOptions(opts)
	if err != nil {
		return nil, err
	}
	body, err := marshalPayload(payload)
	if err != nil {
		return nil, err
	}

	var runAt any // nil means "use the column default, now()"
	if !o.runAt.IsZero() {
		runAt = o.runAt
	}
	var key any
	if o.idempotencyKey != "" {
		key = o.idempotencyKey
	}

	row := db.QueryRow(ctx, `
		INSERT INTO goqueue_jobs (queue, kind, payload, priority, max_attempts, run_at, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, COALESCE($6::timestamptz, now()), $7)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING `+jobColumns,
		o.queue, kind, body, o.priority, o.maxAttempts, runAt, key)

	job, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		// The idempotency key already exists: return the existing job.
		existing, err := scanJob(db.QueryRow(ctx,
			`SELECT `+jobColumns+` FROM goqueue_jobs WHERE idempotency_key = $1`, o.idempotencyKey))
		if err != nil {
			return nil, fmt.Errorf("goqueue: load duplicate job: %w", err)
		}
		return &EnqueueResult{Job: existing, Duplicate: true}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("goqueue: insert job: %w", err)
	}

	if !job.RunAt.After(time.Now()) {
		if _, err := db.Exec(ctx, "SELECT pg_notify($1, $2)", notifyChannel, job.Queue); err != nil {
			return nil, fmt.Errorf("goqueue: notify: %w", err)
		}
	}
	c.metrics.jobEnqueued(job.Queue, job.Kind)
	return &EnqueueResult{Job: job}, nil
}

// BatchJob is one job for EnqueueBatch.
type BatchJob struct {
	Kind     string
	Payload  any
	Queue    string // default "default"
	Priority int
}

// EnqueueBatch inserts many jobs with a single COPY, which is far faster than
// one INSERT per job. Batch jobs do not support idempotency keys or delays.
func (c *Client) EnqueueBatch(ctx context.Context, jobs []BatchJob) (int64, error) {
	if len(jobs) == 0 {
		return 0, nil
	}
	rows := make([][]any, 0, len(jobs))
	queues := map[string]struct{}{}
	for i, j := range jobs {
		if strings.TrimSpace(j.Kind) == "" {
			return 0, fmt.Errorf("goqueue: batch job %d has an empty kind", i)
		}
		q := j.Queue
		if q == "" {
			q = DefaultQueue
		}
		body, err := marshalPayload(j.Payload)
		if err != nil {
			return 0, fmt.Errorf("goqueue: batch job %d: %w", i, err)
		}
		queues[q] = struct{}{}
		rows = append(rows, []any{q, j.Kind, body, j.Priority})
	}
	n, err := c.pool.CopyFrom(ctx, pgx.Identifier{"goqueue_jobs"},
		[]string{"queue", "kind", "payload", "priority"}, pgx.CopyFromRows(rows))
	if err != nil {
		return 0, fmt.Errorf("goqueue: copy jobs: %w", err)
	}
	for q := range queues {
		if _, err := c.pool.Exec(ctx, "SELECT pg_notify($1, $2)", notifyChannel, q); err != nil {
			return n, fmt.Errorf("goqueue: notify: %w", err)
		}
	}
	for _, j := range jobs {
		q := j.Queue
		if q == "" {
			q = DefaultQueue
		}
		c.metrics.jobEnqueued(q, j.Kind)
	}
	return n, nil
}

func scanJob(row pgx.Row) (*Job, error) {
	var j Job
	var status string
	err := row.Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &status, &j.Priority, &j.Attempts,
		&j.MaxAttempts, &j.RunAt, &j.LockedBy, &j.LockedAt, &j.LastError, &j.IdempotencyKey,
		&j.CreatedAt, &j.UpdatedAt, &j.CompletedAt)
	if err != nil {
		return nil, err
	}
	j.Status = Status(status)
	return &j, nil
}

func collectJobs(rows pgx.Rows) ([]*Job, error) {
	defer rows.Close()
	var out []*Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}
