package goqueue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/robfig/cron/v3"
)

// cronParser accepts standard 5-field specs, an optional leading seconds
// field, and descriptors such as @hourly.
var cronParser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

type cronEntry struct {
	name     string
	spec     string
	schedule cron.Schedule
	kind     string
	payload  any
	opts     []EnqueueOption
}

// Scheduler enqueues jobs on cron schedules.
//
// Every tick is enqueued with the idempotency key "cron:<name>:<unix time>",
// so you can run a Scheduler in several processes for high availability and
// each tick still produces exactly one job.
type Scheduler struct {
	client *Client
	log    *slog.Logger
	now    func() time.Time

	mu      sync.Mutex
	entries []*cronEntry
}

// NewScheduler returns an empty scheduler. logger may be nil.
func NewScheduler(client *Client, logger *slog.Logger) *Scheduler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{client: client, log: logger.With("component", "goqueue.scheduler"), now: time.Now}
}

// Add registers a periodic job. name must be unique and stable across
// deploys, because it is part of the idempotency key. Do not use "@every"
// specs if you run several schedulers: their ticks depend on start time, so
// they would not line up across processes.
func (s *Scheduler) Add(name, spec, kind string, payload any, opts ...EnqueueOption) error {
	if name == "" || kind == "" {
		return errors.New("goqueue: cron entry needs a name and a kind")
	}
	sched, err := cronParser.Parse(spec)
	if err != nil {
		return fmt.Errorf("goqueue: bad cron spec %q: %w", spec, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.entries {
		if e.name == name {
			return fmt.Errorf("goqueue: cron entry %q already exists", name)
		}
	}
	s.entries = append(s.entries, &cronEntry{name: name, spec: spec, schedule: sched, kind: kind, payload: payload, opts: opts})
	return nil
}

// Run enqueues jobs as their schedules come due, until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) error {
	s.mu.Lock()
	entries := append([]*cronEntry(nil), s.entries...)
	s.mu.Unlock()
	if len(entries) == 0 {
		<-ctx.Done()
		return nil
	}

	next := make([]time.Time, len(entries))
	now := s.now()
	for i, e := range entries {
		next[i] = e.schedule.Next(now)
	}
	for {
		soonest := next[0]
		for _, t := range next[1:] {
			if t.Before(soonest) {
				soonest = t
			}
		}
		timer := time.NewTimer(time.Until(soonest))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		now := s.now()
		for i, e := range entries {
			if next[i].After(now) {
				continue
			}
			if _, err := s.fire(ctx, e, next[i]); err != nil && ctx.Err() == nil {
				s.log.Error("enqueue cron job failed", "entry", e.name, "err", err)
			}
			next[i] = e.schedule.Next(now)
		}
	}
}

// fire enqueues the job for one tick of e.
func (s *Scheduler) fire(ctx context.Context, e *cronEntry, tick time.Time) (*EnqueueResult, error) {
	key := fmt.Sprintf("cron:%s:%d", e.name, tick.Unix())
	opts := append(append([]EnqueueOption(nil), e.opts...), WithIdempotencyKey(key))
	res, err := s.client.Enqueue(ctx, e.kind, e.payload, opts...)
	if err == nil && !res.Duplicate {
		s.log.Info("cron job enqueued", "entry", e.name, "job_id", res.Job.ID, "tick", tick)
	}
	return res, err
}
