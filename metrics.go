package goqueue

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics holds Prometheus collectors. A nil *Metrics is valid and records nothing.
type Metrics struct {
	enqueued  *prometheus.CounterVec
	processed *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	inflight  *prometheus.GaugeVec
}

// NewMetrics creates the collectors and registers them with reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "goqueue_jobs_enqueued_total",
			Help: "Jobs enqueued, by queue and kind.",
		}, []string{"queue", "kind"}),
		processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "goqueue_jobs_processed_total",
			Help: "Job attempts finished, by queue, kind and outcome (completed, retried, dead, released).",
		}, []string{"queue", "kind", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "goqueue_job_duration_seconds",
			Help:    "Handler run time per attempt.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 16), // 1ms .. ~33s
		}, []string{"queue", "kind"}),
		inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "goqueue_jobs_inflight",
			Help: "Jobs currently being processed by this process.",
		}, []string{"queue"}),
	}
	reg.MustRegister(m.enqueued, m.processed, m.duration, m.inflight)
	return m
}

func (m *Metrics) jobEnqueued(queue, kind string) {
	if m == nil {
		return
	}
	m.enqueued.WithLabelValues(queue, kind).Inc()
}

func (m *Metrics) jobFinished(queue, kind, outcome string, d time.Duration) {
	if m == nil {
		return
	}
	m.processed.WithLabelValues(queue, kind, outcome).Inc()
	m.duration.WithLabelValues(queue, kind).Observe(d.Seconds())
}

func (m *Metrics) inflightAdd(queue string, delta float64) {
	if m == nil {
		return
	}
	m.inflight.WithLabelValues(queue).Add(delta)
}

// QueueDepthCollector exports per-queue job counts, queried from Postgres at
// scrape time.
type QueueDepthCollector struct {
	client *Client
	desc   *prometheus.Desc
}

// NewQueueDepthCollector returns a collector; register it with a registry.
func NewQueueDepthCollector(c *Client) *QueueDepthCollector {
	return &QueueDepthCollector{
		client: c,
		desc: prometheus.NewDesc("goqueue_queue_jobs",
			"Jobs in the table, by queue and status.", []string{"queue", "status"}, nil),
	}
}

// Describe implements prometheus.Collector.
func (q *QueueDepthCollector) Describe(ch chan<- *prometheus.Desc) { ch <- q.desc }

// Collect implements prometheus.Collector.
func (q *QueueDepthCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stats, err := q.client.Stats(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(q.desc, err)
		return
	}
	for _, s := range stats {
		for status, v := range map[string]int64{
			"pending": s.Pending, "scheduled": s.Scheduled, "running": s.Running,
			"completed": s.Completed, "dead": s.Dead,
		} {
			ch <- prometheus.MustNewConstMetric(q.desc, prometheus.GaugeValue, float64(v), s.Queue, status)
		}
	}
}
