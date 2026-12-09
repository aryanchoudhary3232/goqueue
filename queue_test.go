package goqueue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEnqueueAndGet(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()

	res, err := c.Enqueue(ctx, "email.send", map[string]string{"to": "a@example.com"},
		WithQueue("mail"), WithPriority(3), WithMaxAttempts(2))
	if err != nil {
		t.Fatal(err)
	}
	if res.Duplicate {
		t.Fatal("first enqueue reported as duplicate")
	}
	j := mustGet(t, c, res.Job.ID)
	if j.Queue != "mail" || j.Kind != "email.send" || j.Priority != 3 || j.MaxAttempts != 2 || j.Status != StatusPending {
		t.Fatalf("unexpected job: %+v", j)
	}
	var p struct{ To string }
	if err := j.Decode(&p); err != nil || p.To != "a@example.com" {
		t.Fatalf("payload round trip: %+v %v", p, err)
	}
	if _, err := c.GetJob(ctx, 999999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing job: got %v, want ErrNotFound", err)
	}
	if _, err := c.Enqueue(ctx, "", nil); err == nil {
		t.Fatal("empty kind accepted")
	}
}

func TestIdempotencyKey(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()

	first, err := c.Enqueue(ctx, "invoice.charge", map[string]int{"n": 1}, WithIdempotencyKey("order-42"))
	if err != nil {
		t.Fatal(err)
	}
	// Many concurrent duplicates must all resolve to the same job.
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := c.Enqueue(ctx, "invoice.charge", map[string]int{"n": 2}, WithIdempotencyKey("order-42"))
			if err != nil {
				errs <- err
				return
			}
			if !r.Duplicate || r.Job.ID != first.Job.ID {
				errs <- fmt.Errorf("got job %d duplicate=%v, want job %d duplicate", r.Job.ID, r.Duplicate, first.Job.ID)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	jobs, _ := c.ListJobs(ctx, ListFilter{})
	if len(jobs) != 1 {
		t.Fatalf("want 1 job, got %d", len(jobs))
	}
}

func TestEnqueueTxRollback(t *testing.T) {
	pool := testPool(t)
	c := NewClient(pool)
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.EnqueueTx(ctx, tx, "welcome.email", nil); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback(ctx)
	jobs, _ := c.ListJobs(ctx, ListFilter{})
	if len(jobs) != 0 {
		t.Fatalf("rolled back enqueue left %d jobs", len(jobs))
	}

	tx, _ = pool.Begin(ctx)
	if _, err := c.EnqueueTx(ctx, tx, "welcome.email", nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	jobs, _ = c.ListJobs(ctx, ListFilter{})
	if len(jobs) != 1 {
		t.Fatalf("committed enqueue: want 1 job, got %d", len(jobs))
	}
}

func TestClaimOrderAndDelay(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()

	low, _ := c.Enqueue(ctx, "k", nil, WithPriority(0))
	high, _ := c.Enqueue(ctx, "k", nil, WithPriority(10))
	_, _ = c.Enqueue(ctx, "k", nil, WithPriority(100), WithDelay(time.Hour)) // not due yet
	mid, _ := c.Enqueue(ctx, "k", nil, WithPriority(5))
	_, _ = c.Enqueue(ctx, "k", nil, WithQueue("other")) // other queue

	jobs, err := c.claim(ctx, DefaultQueue, "w1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, j := range jobs {
		got = append(got, j.ID)
		if j.Status != StatusRunning || j.Attempts != 1 || j.LockedBy == nil || *j.LockedBy != "w1" {
			t.Errorf("claimed job not locked correctly: %+v", j)
		}
	}
	want := []int64{high.Job.ID, mid.Job.ID, low.Job.ID}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("claim order %v, want %v (delayed and other-queue jobs excluded)", got, want)
	}
	again, _ := c.claim(ctx, DefaultQueue, "w2", 10)
	if len(again) != 0 {
		t.Fatalf("claimed %d jobs that were already running", len(again))
	}
}

func TestWorkerProcessesJobs(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	w := NewWorker(c, WorkerConfig{Concurrency: 4, PollInterval: 50 * time.Millisecond, Logger: quietLogger()})
	var done atomic.Int64
	w.Register("add", func(ctx context.Context, j *Job) error {
		var p struct{ A, B int }
		if err := j.Decode(&p); err != nil {
			return Permanent(err)
		}
		if p.A+p.B != 3 {
			return fmt.Errorf("bad sum")
		}
		done.Add(1)
		return nil
	})
	startWorker(t, w)

	res, err := c.Enqueue(ctx, "add", map[string]int{"A": 1, "B": 2})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "job completed", func() bool {
		return mustGet(t, c, res.Job.ID).Status == StatusCompleted
	})
	j := mustGet(t, c, res.Job.ID)
	if j.CompletedAt == nil || j.LockedBy != nil || j.Attempts != 1 {
		t.Fatalf("completed job fields wrong: %+v", j)
	}
}

func TestNotifyWakesWorkerFast(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	// A long poll interval means only LISTEN/NOTIFY can make this fast.
	w := NewWorker(c, WorkerConfig{PollInterval: time.Minute, Logger: quietLogger()})
	w.Register("ping", func(context.Context, *Job) error { return nil })
	startWorker(t, w)
	time.Sleep(300 * time.Millisecond) // let LISTEN start

	res, _ := c.Enqueue(ctx, "ping", nil)
	waitFor(t, 3*time.Second, "notified job completed", func() bool {
		return mustGet(t, c, res.Job.ID).Status == StatusCompleted
	})
}

func TestRetryThenDeadLetter(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	w := NewWorker(c, WorkerConfig{
		PollInterval: 20 * time.Millisecond,
		Backoff:      func(int) time.Duration { return 10 * time.Millisecond },
		Logger:       quietLogger(),
	})
	var calls atomic.Int64
	w.Register("flaky", func(context.Context, *Job) error {
		calls.Add(1)
		return errors.New("upstream timeout")
	})
	startWorker(t, w)

	res, _ := c.Enqueue(ctx, "flaky", nil, WithMaxAttempts(3))
	waitFor(t, 5*time.Second, "job dead-lettered", func() bool {
		return mustGet(t, c, res.Job.ID).Status == StatusDead
	})
	j := mustGet(t, c, res.Job.ID)
	if j.Attempts != 3 || calls.Load() != 3 {
		t.Fatalf("attempts=%d calls=%d, want 3 and 3", j.Attempts, calls.Load())
	}
	if j.LastError == nil || *j.LastError != "upstream timeout" {
		t.Fatalf("last_error = %v", j.LastError)
	}

	// Admin retry gives it a fresh budget.
	if _, err := c.RetryJob(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "retried job dead again", func() bool {
		return calls.Load() == 6 && mustGet(t, c, res.Job.ID).Status == StatusDead
	})
}

func TestRetrySucceedsEventually(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	w := NewWorker(c, WorkerConfig{
		PollInterval: 20 * time.Millisecond,
		Backoff:      func(int) time.Duration { return 10 * time.Millisecond },
		Logger:       quietLogger(),
	})
	w.Register("third-time-lucky", func(_ context.Context, j *Job) error {
		if j.Attempts < 3 {
			return errors.New("not yet")
		}
		return nil
	})
	startWorker(t, w)
	res, _ := c.Enqueue(ctx, "third-time-lucky", nil)
	waitFor(t, 5*time.Second, "completed on 3rd attempt", func() bool {
		return mustGet(t, c, res.Job.ID).Status == StatusCompleted
	})
	if a := mustGet(t, c, res.Job.ID).Attempts; a != 3 {
		t.Fatalf("attempts = %d, want 3", a)
	}
}

func TestPermanentErrorAndPanicAndUnknownKind(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	w := NewWorker(c, WorkerConfig{PollInterval: 20 * time.Millisecond, Logger: quietLogger()})
	w.Register("perm", func(context.Context, *Job) error { return Permanent(errors.New("malformed")) })
	w.Register("boom", func(context.Context, *Job) error { panic("nil map write") })
	startWorker(t, w)

	perm, _ := c.Enqueue(ctx, "perm", nil, WithMaxAttempts(10))
	boom, _ := c.Enqueue(ctx, "boom", nil, WithMaxAttempts(1))
	unknown, _ := c.Enqueue(ctx, "nobody-handles-this", nil, WithMaxAttempts(10))

	for _, id := range []int64{perm.Job.ID, boom.Job.ID, unknown.Job.ID} {
		id := id
		waitFor(t, 5*time.Second, fmt.Sprintf("job %d dead", id), func() bool {
			return mustGet(t, c, id).Status == StatusDead
		})
	}
	if a := mustGet(t, c, perm.Job.ID).Attempts; a != 1 {
		t.Errorf("permanent error retried: attempts=%d", a)
	}
	if e := mustGet(t, c, boom.Job.ID).LastError; e == nil || len(*e) < 6 || (*e)[:6] != "panic:" {
		t.Errorf("panic not recorded: %v", e)
	}
	if a := mustGet(t, c, unknown.Job.ID).Attempts; a != 1 {
		t.Errorf("unknown kind retried: attempts=%d", a)
	}
}

func TestJobTimeout(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	w := NewWorker(c, WorkerConfig{PollInterval: 20 * time.Millisecond, JobTimeout: 100 * time.Millisecond, Logger: quietLogger()})
	w.Register("slow", func(ctx context.Context, _ *Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	startWorker(t, w)
	res, _ := c.Enqueue(ctx, "slow", nil, WithMaxAttempts(1))
	waitFor(t, 5*time.Second, "timed-out job dead", func() bool {
		return mustGet(t, c, res.Job.ID).Status == StatusDead
	})
	if e := mustGet(t, c, res.Job.ID).LastError; e == nil || *e != context.DeadlineExceeded.Error() {
		t.Fatalf("last_error = %v", e)
	}
}

// The core guarantee: many workers, many jobs, every job runs exactly once.
func TestNoDoubleProcessingAcrossWorkers(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	const nJobs = 2000

	batch := make([]BatchJob, nJobs)
	for i := range batch {
		batch[i] = BatchJob{Kind: "count", Payload: map[string]int{"i": i}}
	}
	if n, err := c.EnqueueBatch(ctx, batch); err != nil || n != nJobs {
		t.Fatalf("batch enqueue: n=%d err=%v", n, err)
	}

	var mu sync.Mutex
	seen := make(map[int]int, nJobs)
	handler := func(_ context.Context, j *Job) error {
		var p struct{ I int }
		if err := j.Decode(&p); err != nil {
			return err
		}
		mu.Lock()
		seen[p.I]++
		mu.Unlock()
		return nil
	}
	for i := 0; i < 5; i++ {
		w := NewWorker(c, WorkerConfig{Concurrency: 8, PollInterval: 20 * time.Millisecond, WorkerID: fmt.Sprintf("w%d", i), Logger: quietLogger()})
		w.Register("count", handler)
		startWorker(t, w)
	}

	waitFor(t, 60*time.Second, "all jobs completed", func() bool {
		s, err := c.Stats(ctx)
		return err == nil && len(s) == 1 && s[0].Completed == nJobs
	})
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != nJobs {
		t.Fatalf("processed %d distinct jobs, want %d", len(seen), nJobs)
	}
	for i, n := range seen {
		if n != 1 {
			t.Fatalf("job %d processed %d times", i, n)
		}
	}
}

func TestGracefulShutdownWaitsForInflight(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	w := NewWorker(c, WorkerConfig{PollInterval: 20 * time.Millisecond, ShutdownTimeout: 5 * time.Second, Logger: quietLogger()})
	started := make(chan struct{})
	w.Register("slow", func(context.Context, *Job) error {
		close(started)
		time.Sleep(300 * time.Millisecond)
		return nil
	})
	stop := startWorker(t, w)
	res, _ := c.Enqueue(ctx, "slow", nil)
	<-started
	stop() // returns only after the job finished
	if s := mustGet(t, c, res.Job.ID).Status; s != StatusCompleted {
		t.Fatalf("status after graceful stop = %s, want completed", s)
	}
}

func TestForcedShutdownReleasesJob(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	w := NewWorker(c, WorkerConfig{PollInterval: 20 * time.Millisecond, ShutdownTimeout: 100 * time.Millisecond, Logger: quietLogger()})
	started := make(chan struct{})
	w.Register("stuck", func(ctx context.Context, _ *Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	stop := startWorker(t, w)
	res, _ := c.Enqueue(ctx, "stuck", nil, WithMaxAttempts(1))
	<-started
	stop()
	j := mustGet(t, c, res.Job.ID)
	// Released, not dead: the interrupted attempt is given back.
	if j.Status != StatusPending || j.Attempts != 0 || j.LockedBy != nil {
		t.Fatalf("after forced stop: status=%s attempts=%d locked_by=%v", j.Status, j.Attempts, j.LockedBy)
	}
}

func TestRescueStaleLock(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()

	// Simulate a worker that claimed a job and then crashed.
	res, _ := c.Enqueue(ctx, "work", nil)
	if jobs, err := c.claim(ctx, DefaultQueue, "crashed-worker", 1); err != nil || len(jobs) != 1 {
		t.Fatalf("claim: %v %d", err, len(jobs))
	}
	if _, err := c.pool.Exec(ctx, `UPDATE goqueue_jobs SET locked_at = now() - interval '10 minutes' WHERE id = $1`, res.Job.ID); err != nil {
		t.Fatal(err)
	}

	// The crashed worker's late result must not be accepted after rescue.
	n, err := c.rescueStale(ctx, DefaultQueue, time.Minute)
	if err != nil || n != 1 {
		t.Fatalf("rescue: n=%d err=%v", n, err)
	}
	if owned, _ := c.complete(ctx, res.Job.ID, "crashed-worker"); owned {
		t.Fatal("stale worker completed a rescued job")
	}

	w := NewWorker(c, WorkerConfig{PollInterval: 20 * time.Millisecond, Logger: quietLogger()})
	w.Register("work", func(context.Context, *Job) error { return nil })
	startWorker(t, w)
	waitFor(t, 5*time.Second, "rescued job completed", func() bool {
		return mustGet(t, c, res.Job.ID).Status == StatusCompleted
	})
}

func TestHeartbeatKeepsLongJobAlive(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()
	// Lock timeout 300ms, job takes 1s: without heartbeats the rescuer would steal it.
	var runs atomic.Int64
	mk := func(id string) *Worker {
		w := NewWorker(c, WorkerConfig{
			PollInterval: 20 * time.Millisecond, LockTimeout: 300 * time.Millisecond,
			WorkerID: id, Logger: quietLogger(),
		})
		w.Register("long", func(context.Context, *Job) error {
			runs.Add(1)
			time.Sleep(time.Second)
			return nil
		})
		return w
	}
	startWorker(t, mk("a"))
	startWorker(t, mk("b"))
	res, _ := c.Enqueue(ctx, "long", nil)
	waitFor(t, 5*time.Second, "long job completed", func() bool {
		return mustGet(t, c, res.Job.ID).Status == StatusCompleted
	})
	if r := runs.Load(); r != 1 {
		t.Fatalf("long job ran %d times, want 1", r)
	}
}

func TestStatsListDeletePrune(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()

	a, _ := c.Enqueue(ctx, "x", nil, WithQueue("q1"))
	_, _ = c.Enqueue(ctx, "y", nil, WithQueue("q1"), WithDelay(time.Hour))
	_, _ = c.Enqueue(ctx, "x", nil, WithQueue("q2"))

	stats, err := c.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) != 2 || stats[0].Queue != "q1" || stats[0].Pending != 1 || stats[0].Scheduled != 1 || stats[1].Pending != 1 {
		t.Fatalf("stats: %+v", stats)
	}

	jobs, _ := c.ListJobs(ctx, ListFilter{Queue: "q1", Kind: "x"})
	if len(jobs) != 1 || jobs[0].ID != a.Job.ID {
		t.Fatalf("filtered list: %+v", jobs)
	}

	if _, err := c.RetryJob(ctx, a.Job.ID); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("retry of pending job: got %v, want ErrInvalidState", err)
	}
	if err := c.DeleteJob(ctx, a.Job.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteJob(ctx, a.Job.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second delete: got %v, want ErrNotFound", err)
	}

	// Prune: mark one completed long ago.
	if _, err := c.pool.Exec(ctx, `UPDATE goqueue_jobs SET status='completed', completed_at = now() - interval '2 days' WHERE queue='q2'`); err != nil {
		t.Fatal(err)
	}
	n, err := c.PruneCompleted(ctx, 24*time.Hour)
	if err != nil || n != 1 {
		t.Fatalf("prune: n=%d err=%v", n, err)
	}
}

func TestSchedulerDedupesAcrossInstances(t *testing.T) {
	c := NewClient(testPool(t))
	ctx := context.Background()

	s1 := NewScheduler(c, quietLogger())
	s2 := NewScheduler(c, quietLogger())
	for _, s := range []*Scheduler{s1, s2} {
		if err := s.Add("nightly-report", "0 2 * * *", "report.build", map[string]string{"type": "daily"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s1.Add("nightly-report", "* * * * *", "x", nil); err == nil {
		t.Fatal("duplicate entry name accepted")
	}
	if err := s1.Add("bad", "not a cron", "x", nil); err == nil {
		t.Fatal("bad spec accepted")
	}

	tick := time.Date(2026, 1, 2, 2, 0, 0, 0, time.UTC)
	r1, err := s1.fire(ctx, s1.entries[0], tick)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s2.fire(ctx, s2.entries[0], tick)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Duplicate || !r2.Duplicate || r1.Job.ID != r2.Job.ID {
		t.Fatalf("same tick from two schedulers made two jobs: %+v %+v", r1, r2)
	}
	r3, _ := s1.fire(ctx, s1.entries[0], tick.Add(24*time.Hour))
	if r3.Duplicate {
		t.Fatal("next day's tick treated as duplicate")
	}
}

func TestSchedulerRunEnqueuesOnTick(t *testing.T) {
	c := NewClient(testPool(t))
	s := NewScheduler(c, quietLogger())
	if err := s.Add("every-second", "* * * * * *", "tick", nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()
	waitFor(t, 4*time.Second, "two cron ticks", func() bool {
		jobs, _ := c.ListJobs(context.Background(), ListFilter{Kind: "tick"})
		return len(jobs) >= 2
	})
}
