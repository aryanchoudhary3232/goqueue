// Command bench measures goqueue throughput and latency.
//
//	go run ./cmd/bench -jobs 50000 -workers 4 -concurrency 16
//
// It enqueues jobs into a fresh queue with COPY, starts N workers with a no-op
// handler, and reports jobs/second plus enqueue-to-completion latency.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/aryan-choudhary3232/goqueue"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	jobs := flag.Int("jobs", 20000, "number of jobs")
	workers := flag.Int("workers", 4, "number of worker instances")
	concurrency := flag.Int("concurrency", 16, "concurrency per worker")
	work := flag.Duration("work", 0, "simulated handler time per job")
	flag.Parse()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL is required")
		os.Exit(1)
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dbURL)
	must(err)
	cfg.MaxConns = int32(*workers*4 + 8)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(err)
	defer pool.Close()
	must(goqueue.Migrate(ctx, pool))
	c := goqueue.NewClient(pool)

	queue := fmt.Sprintf("bench-%d", time.Now().UnixNano())
	batch := make([]goqueue.BatchJob, *jobs)
	for i := range batch {
		batch[i] = goqueue.BatchJob{Kind: "noop", Queue: queue, Payload: map[string]int{"i": i}}
	}
	t0 := time.Now()
	_, err = c.EnqueueBatch(ctx, batch)
	must(err)
	enqueueTook := time.Since(t0)

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	start := time.Now()
	for i := 0; i < *workers; i++ {
		w := goqueue.NewWorker(c, goqueue.WorkerConfig{
			Queue: queue, Concurrency: *concurrency, PollInterval: 50 * time.Millisecond,
			WorkerID: fmt.Sprintf("bench-%d", i), Logger: quiet,
		})
		w.Register("noop", func(ctx context.Context, _ *goqueue.Job) error {
			if *work > 0 {
				time.Sleep(*work)
			}
			return nil
		})
		wg.Add(1)
		go func() { defer wg.Done(); _ = w.Run(runCtx) }()
	}

	for {
		var done int
		must(pool.QueryRow(ctx, `SELECT count(*) FROM goqueue_jobs WHERE queue=$1 AND status='completed'`, queue).Scan(&done))
		if done == *jobs {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	took := time.Since(start)
	cancel()
	wg.Wait()

	var p99 float64
	must(pool.QueryRow(ctx, `
		SELECT percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM completed_at - created_at))
		FROM goqueue_jobs WHERE queue = $1`, queue).Scan(&p99))
	_, _ = pool.Exec(ctx, `DELETE FROM goqueue_jobs WHERE queue = $1`, queue)

	fmt.Printf("jobs:          %d\n", *jobs)
	fmt.Printf("workers:       %d x concurrency %d\n", *workers, *concurrency)
	fmt.Printf("enqueue (COPY): %s (%.0f jobs/s)\n", enqueueTook.Round(time.Millisecond), float64(*jobs)/enqueueTook.Seconds())
	fmt.Printf("process:       %s (%.0f jobs/s)\n", took.Round(time.Millisecond), float64(*jobs)/took.Seconds())
	fmt.Printf("p99 enqueue->done latency: %.2fs (all jobs were enqueued up front)\n", p99)
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
