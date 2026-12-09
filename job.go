// Package goqueue is a durable, Postgres-backed background job queue.
//
// Jobs live in a single table. Workers claim jobs with
// SELECT ... FOR UPDATE SKIP LOCKED, so any number of worker processes can
// share one queue without double-processing a job. Failed jobs are retried
// with exponential backoff and moved to a dead-letter state once they run out
// of attempts.
package goqueue

import (
	"encoding/json"
	"errors"
	"time"
)

// Status is the lifecycle state of a job.
type Status string

const (
	StatusPending   Status = "pending"   // waiting to run (new, scheduled, or retrying)
	StatusRunning   Status = "running"   // claimed by a worker
	StatusCompleted Status = "completed" // handler returned nil
	StatusDead      Status = "dead"      // out of attempts or failed permanently (dead-letter)
)

// DefaultQueue is used when no queue is given.
const DefaultQueue = "default"

// Job is one unit of work stored in Postgres.
type Job struct {
	ID             int64           `json:"id"`
	Queue          string          `json:"queue"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	Status         Status          `json:"status"`
	Priority       int             `json:"priority"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	RunAt          time.Time       `json:"run_at"`
	LockedBy       *string         `json:"locked_by,omitempty"`
	LockedAt       *time.Time      `json:"locked_at,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	CompletedAt    *time.Time      `json:"completed_at,omitempty"`
}

// Decode unmarshals the job payload into v.
func (j *Job) Decode(v any) error {
	return json.Unmarshal(j.Payload, v)
}

// ErrNotFound is returned when a job id does not exist.
var ErrNotFound = errors.New("goqueue: job not found")

// ErrInvalidState is returned when an admin action does not fit the job's
// current status (for example retrying a running job).
var ErrInvalidState = errors.New("goqueue: job is not in a valid state for this action")

// permanentError marks a handler error that must not be retried.
type permanentError struct{ err error }

func (p *permanentError) Error() string { return p.err.Error() }
func (p *permanentError) Unwrap() error { return p.err }

// Permanent wraps err so the worker sends the job straight to the
// dead-letter state instead of retrying it. Use it for errors that will never
// succeed on retry, such as a malformed payload.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err was wrapped with Permanent.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}
