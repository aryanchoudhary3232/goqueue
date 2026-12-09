// Command goqueued runs the goqueue admin API, Prometheus metrics and,
// optionally, demo workers that generate traffic for the dashboard.
//
// Environment:
//
//	DATABASE_URL    Postgres URL (required)
//	ADDR            listen address (default :8080)
//	DASHBOARD_DIR   serve a static dashboard build from this folder at /
//	CORS_ORIGIN     allow this origin to call the API (e.g. http://localhost:3000)
//	DEMO            "true" to run demo workers and a demo producer
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/aryan-choudhary3232/goqueue"
	"github.com/aryan-choudhary3232/goqueue/admin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	addr := envOr("ADDR", ":8080")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pool.Close()
	if err := goqueue.Migrate(ctx, pool); err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metrics := goqueue.NewMetrics(reg)
	client := goqueue.NewClient(pool, goqueue.WithClientMetrics(metrics))
	reg.MustRegister(goqueue.NewQueueDepthCollector(client))

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/", admin.NewHandler(client, admin.Options{
		AllowedOrigin: os.Getenv("CORS_ORIGIN"),
		DashboardDir:  os.Getenv("DASHBOARD_DIR"),
		Logger:        log,
	}))
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	var wg sync.WaitGroup
	if os.Getenv("DEMO") == "true" {
		startDemo(ctx, &wg, client, metrics, log)
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("goqueued listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		return err
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	wg.Wait()
	return nil
}

// startDemo runs workers with fake handlers and a producer, so the dashboard
// has live data to show.
func startDemo(ctx context.Context, wg *sync.WaitGroup, c *goqueue.Client, m *goqueue.Metrics, log *slog.Logger) {
	work := func(min, max time.Duration, failRate float64) goqueue.Handler {
		return func(ctx context.Context, j *goqueue.Job) error {
			d := min + time.Duration(rand.Int64N(int64(max-min)))
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return ctx.Err()
			}
			if rand.Float64() < failRate {
				return errors.New("demo: simulated upstream failure")
			}
			return nil
		}
	}
	for _, q := range []string{"default", "emails"} {
		w := goqueue.NewWorker(c, goqueue.WorkerConfig{
			Queue: q, Concurrency: 8, Metrics: m, Logger: log,
			Backoff: goqueue.ExponentialBackoff(2*time.Second, time.Minute, 0.2),
		})
		w.Register("email.send", work(50*time.Millisecond, 400*time.Millisecond, 0.15))
		w.Register("report.generate", work(300*time.Millisecond, 2*time.Second, 0.05))
		w.Register("image.resize", work(20*time.Millisecond, 150*time.Millisecond, 0.02))
		wg.Add(1)
		go func() { defer wg.Done(); _ = w.Run(ctx) }()
	}

	s := goqueue.NewScheduler(c, log)
	_ = s.Add("demo-report", "*/30 * * * * *", "report.generate", map[string]string{"type": "half-minute"})
	wg.Add(1)
	go func() { defer wg.Done(); _ = s.Run(ctx) }()

	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(300 * time.Millisecond)
		defer t.Stop()
		kinds := []struct{ kind, queue string }{
			{"email.send", "emails"}, {"image.resize", "default"}, {"image.resize", "default"},
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				k := kinds[rand.IntN(len(kinds))]
				_, _ = c.Enqueue(ctx, k.kind, map[string]int{"n": rand.IntN(1000)},
					goqueue.WithQueue(k.queue), goqueue.WithPriority(rand.IntN(3)), goqueue.WithMaxAttempts(3))
			}
		}
	}()
	log.Info("demo workers and producer started")
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
