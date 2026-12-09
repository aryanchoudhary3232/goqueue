package goqueue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// Handler processes one job. Returning nil completes the job; returning an
// error schedules a retry (or dead-letters the job when it is out of
// attempts, or when the error is wrapped with Permanent). ctx is cancelled
// when the job times out or the worker is forced to stop.
type Handler func(ctx context.Context, job *Job) error

// WorkerConfig configures a Worker. Zero values get sensible defaults.
type WorkerConfig struct {
	Queue           string        // default "default"
	Concurrency     int           // max jobs in flight; default 10
	PollInterval    time.Duration // fallback poll when no notification arrives; default 1s
	JobTimeout      time.Duration // per-attempt deadline; default 5m
	LockTimeout     time.Duration // a running job with no heartbeat for this long is rescued; default 1m
	ShutdownTimeout time.Duration // how long Run waits for in-flight jobs after ctx is cancelled; default 30s
	Backoff         BackoffFunc   // default DefaultBackoff
	WorkerID        string        // default host-pid-random
	Logger          *slog.Logger  // default slog.Default()
	Metrics         *Metrics      // optional
	DisableListen   bool          // poll only; do not use LISTEN/NOTIFY
}

func (c *WorkerConfig) setDefaults() {
	if c.Queue == "" {
		c.Queue = DefaultQueue
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 10
	}
	if c.PollInterval <= 0 {
		c.PollInterval = time.Second
	}
	if c.JobTimeout <= 0 {
		c.JobTimeout = 5 * time.Minute
	}
	if c.LockTimeout <= 0 {
		c.LockTimeout = time.Minute
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 30 * time.Second
	}
	if c.Backoff == nil {
		c.Backoff = DefaultBackoff
	}
	if c.WorkerID == "" {
		c.WorkerID = defaultWorkerID()
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

func defaultWorkerID() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "worker"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b))
}

// Worker claims and runs jobs from one queue.
type Worker struct {
	client *Client
	cfg    WorkerConfig
	log    *slog.Logger

	mu       sync.RWMutex
	handlers map[string]Handler

	running  atomic.Bool
	inflight atomic.Int64
}

// NewWorker returns a worker for cfg.Queue. Register handlers, then call Run.
func NewWorker(client *Client, cfg WorkerConfig) *Worker {
	cfg.setDefaults()
	return &Worker{
		client:   client,
		cfg:      cfg,
		log:      cfg.Logger.With("component", "goqueue.worker", "queue", cfg.Queue, "worker_id", cfg.WorkerID),
		handlers: map[string]Handler{},
	}
}

// ID returns the worker id written to locked_by.
func (w *Worker) ID() string { return w.cfg.WorkerID }

// Register sets the handler for a job kind, replacing any previous one.
func (w *Worker) Register(kind string, h Handler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handlers[kind] = h
}

func (w *Worker) handler(kind string) Handler {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.handlers[kind]
}

// Inflight returns how many jobs this worker is running right now.
func (w *Worker) Inflight() int { return int(w.inflight.Load()) }

// Run processes jobs until ctx is cancelled, then stops claiming new jobs and
// waits up to ShutdownTimeout for in-flight jobs. Jobs still running after
// that are cancelled and released back to the queue without using up an
// attempt.
func (w *Worker) Run(ctx context.Context) error {
	if !w.running.CompareAndSwap(false, true) {
		return errors.New("goqueue: worker is already running")
	}
	defer w.running.Store(false)

	// Jobs run on hardCtx, not ctx, so that cancelling ctx starts a graceful
	// shutdown instead of killing jobs mid-flight.
	hardCtx, hardCancel := context.WithCancel(context.Background())
	defer hardCancel()

	wake := make(chan struct{}, 1)
	slotFree := make(chan struct{}, 1)
	signal := func(ch chan struct{}) {
		select {
		case ch <- struct{}{}:
		default:
		}
	}

	var bg sync.WaitGroup
	if !w.cfg.DisableListen {
		bg.Add(1)
		go func() { defer bg.Done(); w.listen(ctx, func() { signal(wake) }) }()
	}
	bg.Add(1)
	go func() { defer bg.Done(); w.rescueLoop(ctx) }()

	w.log.Info("worker started", "concurrency", w.cfg.Concurrency)
	var jobs sync.WaitGroup
	poll := time.NewTimer(0)
	defer poll.Stop()

	for ctx.Err() == nil {
		free := w.cfg.Concurrency - int(w.inflight.Load())
		if free > 0 {
			claimed, err := w.client.claim(ctx, w.cfg.Queue, w.cfg.WorkerID, free)
			if err != nil && ctx.Err() == nil {
				w.log.Error("claim jobs failed", "err", err)
			}
			for _, job := range claimed {
				w.inflight.Add(1)
				w.cfg.Metrics.inflightAdd(w.cfg.Queue, 1)
				jobs.Add(1)
				go func(job *Job) {
					defer func() {
						w.inflight.Add(-1)
						w.cfg.Metrics.inflightAdd(w.cfg.Queue, -1)
						jobs.Done()
						signal(slotFree)
					}()
					w.process(hardCtx, job)
				}(job)
			}
			if err == nil && len(claimed) == free {
				continue // there may be more work; claim again once a slot frees up
			}
		}
		if !poll.Stop() {
			select {
			case <-poll.C:
			default:
			}
		}
		poll.Reset(w.cfg.PollInterval)
		select {
		case <-ctx.Done():
		case <-wake:
		case <-slotFree:
		case <-poll.C:
		}
	}

	w.log.Info("worker stopping; waiting for in-flight jobs", "inflight", w.inflight.Load())
	done := make(chan struct{})
	go func() { jobs.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.cfg.ShutdownTimeout):
		w.log.Warn("shutdown timeout reached; cancelling in-flight jobs", "inflight", w.inflight.Load())
		hardCancel()
		<-done
	}
	bg.Wait()
	w.log.Info("worker stopped")
	return nil
}

func (w *Worker) process(hardCtx context.Context, job *Job) {
	log := w.log.With("job_id", job.ID, "kind", job.Kind, "attempt", job.Attempts)
	start := time.Now()

	var runErr error
	if h := w.handler(job.Kind); h == nil {
		runErr = Permanent(fmt.Errorf("no handler registered for kind %q", job.Kind))
	} else {
		jobCtx, cancel := context.WithTimeout(hardCtx, w.cfg.JobTimeout)
		hbDone := make(chan struct{})
		go w.heartbeat(jobCtx, job.ID, hbDone)
		runErr = safeRun(jobCtx, h, job)
		cancel()
		<-hbDone
	}
	elapsed := time.Since(start)

	// Write the result with a fresh context: the job's own context may be done.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var outcome string
	var owned bool
	var err error
	switch {
	case runErr == nil:
		outcome = "completed"
		owned, err = w.client.complete(ctx, job.ID, w.cfg.WorkerID)
	case hardCtx.Err() != nil:
		outcome = "released"
		owned, err = w.client.release(ctx, job.ID, w.cfg.WorkerID)
	case IsPermanent(runErr) || job.Attempts >= job.MaxAttempts:
		outcome = "dead"
		owned, err = w.client.markDead(ctx, job.ID, w.cfg.WorkerID, runErr.Error())
	default:
		outcome = "retried"
		delay := w.cfg.Backoff(job.Attempts)
		owned, err = w.client.retryLater(ctx, job.ID, w.cfg.WorkerID, delay, runErr.Error())
		log = log.With("retry_in", delay.Round(time.Millisecond))
	}
	w.cfg.Metrics.jobFinished(job.Queue, job.Kind, outcome, elapsed)

	switch {
	case err != nil:
		log.Error("could not record job result", "outcome", outcome, "err", err)
	case !owned:
		// Another worker rescued this job after our lock expired. Its result wins.
		log.Warn("job lock was lost before the result was saved; result discarded", "outcome", outcome)
	case runErr != nil:
		log.Warn("job failed", "outcome", outcome, "err", runErr, "took", elapsed)
	default:
		log.Debug("job completed", "took", elapsed)
	}
}

// safeRun calls h and turns a panic into an error so one bad job cannot crash the worker.
func safeRun(ctx context.Context, h Handler, job *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			stack := string(debug.Stack())
			if len(stack) > 2000 {
				stack = stack[:2000]
			}
			err = fmt.Errorf("panic: %v\n%s", r, stack)
		}
	}()
	return h(ctx, job)
}

// heartbeat keeps locked_at fresh while the handler runs, so long jobs are not
// mistaken for crashed ones.
func (w *Worker) heartbeat(ctx context.Context, id int64, done chan<- struct{}) {
	defer close(done)
	t := time.NewTicker(w.cfg.LockTimeout / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := w.client.pool.Exec(ctx, `
				UPDATE goqueue_jobs SET locked_at = now()
				WHERE id = $1 AND status = 'running' AND locked_by = $2`, id, w.cfg.WorkerID); err != nil && ctx.Err() == nil {
				w.log.Warn("heartbeat failed", "job_id", id, "err", err)
			}
		}
	}
}

func (w *Worker) rescueLoop(ctx context.Context) {
	t := time.NewTicker(w.cfg.LockTimeout / 2)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n, err := w.client.rescueStale(ctx, w.cfg.Queue, w.cfg.LockTimeout)
			if err != nil && ctx.Err() == nil {
				w.log.Error("rescue stale jobs failed", "err", err)
			} else if n > 0 {
				w.log.Warn("rescued jobs with expired locks", "count", n)
			}
		}
	}
}

// listen holds a LISTEN connection and calls poke whenever a job is enqueued
// on this worker's queue. It reconnects with backoff if the connection drops.
func (w *Worker) listen(ctx context.Context, poke func()) {
	backoff := 500 * time.Millisecond
	for ctx.Err() == nil {
		err := w.listenOnce(ctx, poke)
		if ctx.Err() != nil {
			return
		}
		w.log.Warn("listen connection lost; reconnecting", "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (w *Worker) listenOnce(ctx context.Context, poke func()) error {
	conn, err := w.client.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer func() {
		uctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		// Do not hand a listening connection back to the pool.
		if _, err := conn.Exec(uctx, "UNLISTEN *"); err != nil {
			_ = conn.Conn().Close(uctx)
		}
		conn.Release()
	}()
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{notifyChannel}.Sanitize()); err != nil {
		return err
	}
	poke() // catch anything enqueued while we were disconnected
	for {
		n, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			return err
		}
		if n.Payload == w.cfg.Queue {
			poke()
		}
	}
}

// ---- state transitions -------------------------------------------------------

var jobColumnsJ = prefixColumns("j.")

func prefixColumns(prefix string) string {
	parts := strings.Split(jobColumns, ",")
	for i, p := range parts {
		parts[i] = prefix + strings.TrimSpace(p)
	}
	return strings.Join(parts, ", ")
}

// claim locks up to limit ready jobs for workerID. FOR UPDATE SKIP LOCKED lets
// concurrent workers each grab different rows without blocking each other.
func (c *Client) claim(ctx context.Context, queue, workerID string, limit int) ([]*Job, error) {
	rows, err := c.pool.Query(ctx, `
		WITH next AS MATERIALIZED (
			SELECT id FROM goqueue_jobs
			WHERE queue = $1 AND status = 'pending' AND run_at <= now()
			ORDER BY priority DESC, run_at, id
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE goqueue_jobs j
		SET status = 'running', locked_by = $2, locked_at = now(),
		    attempts = j.attempts + 1, updated_at = now()
		FROM next
		WHERE j.id = next.id
		RETURNING `+jobColumnsJ, queue, workerID, limit)
	if err != nil {
		return nil, err
	}
	jobs, err := collectJobs(rows)
	if err != nil {
		return nil, err
	}
	// RETURNING order is unspecified; start the most important jobs first.
	sort.Slice(jobs, func(a, b int) bool {
		if jobs[a].Priority != jobs[b].Priority {
			return jobs[a].Priority > jobs[b].Priority
		}
		if !jobs[a].RunAt.Equal(jobs[b].RunAt) {
			return jobs[a].RunAt.Before(jobs[b].RunAt)
		}
		return jobs[a].ID < jobs[b].ID
	})
	return jobs, nil
}

func truncateErr(s string) string {
	const max = 4000
	if len(s) > max {
		return s[:max] + "…"
	}
	return s
}

// Each transition only applies if this worker still owns the job. The bool
// result is false when the lock was lost (the job was rescued by another worker).

func (c *Client) complete(ctx context.Context, id int64, workerID string) (bool, error) {
	tag, err := c.pool.Exec(ctx, `
		UPDATE goqueue_jobs
		SET status = 'completed', completed_at = now(), locked_by = NULL, locked_at = NULL, updated_at = now()
		WHERE id = $1 AND status = 'running' AND locked_by = $2`, id, workerID)
	return tag.RowsAffected() == 1, err
}

func (c *Client) retryLater(ctx context.Context, id int64, workerID string, delay time.Duration, msg string) (bool, error) {
	tag, err := c.pool.Exec(ctx, `
		UPDATE goqueue_jobs
		SET status = 'pending', run_at = now() + $3::interval, last_error = $4,
		    locked_by = NULL, locked_at = NULL, updated_at = now()
		WHERE id = $1 AND status = 'running' AND locked_by = $2`, id, workerID, delay, truncateErr(msg))
	return tag.RowsAffected() == 1, err
}

func (c *Client) markDead(ctx context.Context, id int64, workerID, msg string) (bool, error) {
	tag, err := c.pool.Exec(ctx, `
		UPDATE goqueue_jobs
		SET status = 'dead', last_error = $3, locked_by = NULL, locked_at = NULL, updated_at = now()
		WHERE id = $1 AND status = 'running' AND locked_by = $2`, id, workerID, truncateErr(msg))
	return tag.RowsAffected() == 1, err
}

// release returns a job interrupted by shutdown to the queue and gives back the attempt.
func (c *Client) release(ctx context.Context, id int64, workerID string) (bool, error) {
	tag, err := c.pool.Exec(ctx, `
		UPDATE goqueue_jobs
		SET status = 'pending', attempts = GREATEST(attempts - 1, 0), run_at = now(),
		    locked_by = NULL, locked_at = NULL, updated_at = now()
		WHERE id = $1 AND status = 'running' AND locked_by = $2`, id, workerID)
	return tag.RowsAffected() == 1, err
}

// rescueStale requeues running jobs whose worker stopped heartbeating
// (crashed, was killed, or lost its database connection).
func (c *Client) rescueStale(ctx context.Context, queue string, lockTimeout time.Duration) (int64, error) {
	tag, err := c.pool.Exec(ctx, `
		UPDATE goqueue_jobs
		SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'pending' END,
		    last_error = 'lock expired: worker stopped heartbeating (crash, kill or lost connection)',
		    run_at = now(), locked_by = NULL, locked_at = NULL, updated_at = now()
		WHERE queue = $1 AND status = 'running' AND locked_at < now() - $2::interval`, queue, lockTimeout)
	return tag.RowsAffected(), err
}
