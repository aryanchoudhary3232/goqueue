package goqueue

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// GetJob loads one job by id.
func (c *Client) GetJob(ctx context.Context, id int64) (*Job, error) {
	j, err := scanJob(c.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM goqueue_jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return j, err
}

// ListFilter narrows ListJobs. Empty fields match everything.
type ListFilter struct {
	Queue  string
	Status Status
	Kind   string
	Limit  int // default 50, max 500
	Offset int
}

// ListJobs returns jobs newest first.
func (c *Client) ListJobs(ctx context.Context, f ListFilter) ([]*Job, error) {
	if f.Limit <= 0 {
		f.Limit = 50
	}
	if f.Limit > 500 {
		f.Limit = 500
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	var where []string
	var args []any
	add := func(clause string, v any) {
		args = append(args, v)
		where = append(where, fmt.Sprintf(clause, len(args)))
	}
	if f.Queue != "" {
		add("queue = $%d", f.Queue)
	}
	if f.Status != "" {
		add("status = $%d", string(f.Status))
	}
	if f.Kind != "" {
		add("kind = $%d", f.Kind)
	}
	q := `SELECT ` + jobColumns + ` FROM goqueue_jobs`
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	args = append(args, f.Limit, f.Offset)
	q += fmt.Sprintf(" ORDER BY id DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args))

	rows, err := c.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("goqueue: list jobs: %w", err)
	}
	return collectJobs(rows)
}

// QueueStats summarises one queue.
type QueueStats struct {
	Queue     string `json:"queue"`
	Pending   int64  `json:"pending"`   // ready to run now
	Scheduled int64  `json:"scheduled"` // pending but run_at is in the future (delayed or backing off)
	Running   int64  `json:"running"`
	Completed int64  `json:"completed"`
	Dead      int64  `json:"dead"`
	// CompletedLastMinute is a rough throughput figure.
	CompletedLastMinute int64 `json:"completed_last_minute"`
}

// Stats returns per-queue counts, ordered by queue name.
func (c *Client) Stats(ctx context.Context) ([]QueueStats, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT queue,
		       count(*) FILTER (WHERE status = 'pending' AND run_at <= now()),
		       count(*) FILTER (WHERE status = 'pending' AND run_at >  now()),
		       count(*) FILTER (WHERE status = 'running'),
		       count(*) FILTER (WHERE status = 'completed'),
		       count(*) FILTER (WHERE status = 'dead'),
		       count(*) FILTER (WHERE status = 'completed' AND completed_at > now() - interval '1 minute')
		FROM goqueue_jobs
		GROUP BY queue
		ORDER BY queue`)
	if err != nil {
		return nil, fmt.Errorf("goqueue: stats: %w", err)
	}
	defer rows.Close()
	out := []QueueStats{}
	for rows.Next() {
		var s QueueStats
		if err := rows.Scan(&s.Queue, &s.Pending, &s.Scheduled, &s.Running, &s.Completed, &s.Dead, &s.CompletedLastMinute); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// RetryJob moves a dead job back to pending with a fresh attempt budget so it
// runs again as soon as a worker is free.
func (c *Client) RetryJob(ctx context.Context, id int64) (*Job, error) {
	j, err := scanJob(c.pool.QueryRow(ctx, `
		UPDATE goqueue_jobs
		SET status = 'pending', attempts = 0, run_at = now(), locked_by = NULL, locked_at = NULL,
		    completed_at = NULL, updated_at = now()
		WHERE id = $1 AND status = 'dead'
		RETURNING `+jobColumns, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, c.notFoundOrState(ctx, id)
	}
	if err != nil {
		return nil, fmt.Errorf("goqueue: retry job: %w", err)
	}
	if _, err := c.pool.Exec(ctx, "SELECT pg_notify($1, $2)", notifyChannel, j.Queue); err != nil {
		return nil, fmt.Errorf("goqueue: notify: %w", err)
	}
	return j, nil
}

// DeleteJob removes a job that is not currently running.
func (c *Client) DeleteJob(ctx context.Context, id int64) error {
	tag, err := c.pool.Exec(ctx, `DELETE FROM goqueue_jobs WHERE id = $1 AND status <> 'running'`, id)
	if err != nil {
		return fmt.Errorf("goqueue: delete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return c.notFoundOrState(ctx, id)
	}
	return nil
}

// PruneCompleted deletes completed jobs that finished more than olderThan ago
// and returns how many were removed.
func (c *Client) PruneCompleted(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := c.pool.Exec(ctx,
		`DELETE FROM goqueue_jobs WHERE status = 'completed' AND completed_at < now() - $1::interval`,
		olderThan)
	if err != nil {
		return 0, fmt.Errorf("goqueue: prune: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (c *Client) notFoundOrState(ctx context.Context, id int64) error {
	var exists bool
	if err := c.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM goqueue_jobs WHERE id = $1)`, id).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	return ErrInvalidState
}
