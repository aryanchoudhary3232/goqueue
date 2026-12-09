// Package admin exposes a goqueue Client over a small JSON HTTP API, used by
// the dashboard.
package admin

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/aryan-choudhary3232/goqueue"
)

// Options configures the handler.
type Options struct {
	// AllowedOrigin, if set, is sent as Access-Control-Allow-Origin so a
	// dashboard on another origin (e.g. `next dev`) can call the API.
	AllowedOrigin string
	// DashboardDir, if set, is served at / (a static Next.js export).
	DashboardDir string
	Logger       *slog.Logger
}

type api struct {
	client *goqueue.Client
	log    *slog.Logger
}

// NewHandler returns an http.Handler with these routes:
//
//	GET    /healthz
//	GET    /api/stats
//	GET    /api/jobs?queue=&status=&kind=&limit=&offset=
//	POST   /api/jobs
//	GET    /api/jobs/{id}
//	POST   /api/jobs/{id}/retry
//	DELETE /api/jobs/{id}
func NewHandler(client *goqueue.Client, opts Options) http.Handler {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	a := &api{client: client, log: opts.Logger.With("component", "goqueue.admin")}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", a.health)
	mux.HandleFunc("GET /api/stats", a.stats)
	mux.HandleFunc("GET /api/jobs", a.listJobs)
	mux.HandleFunc("POST /api/jobs", a.enqueue)
	mux.HandleFunc("GET /api/jobs/{id}", a.getJob)
	mux.HandleFunc("POST /api/jobs/{id}/retry", a.retryJob)
	mux.HandleFunc("DELETE /api/jobs/{id}", a.deleteJob)
	if opts.DashboardDir != "" {
		mux.Handle("GET /", http.FileServer(http.Dir(opts.DashboardDir)))
	}
	return cors(opts.AllowedOrigin, mux)
}

func cors(origin string, next http.Handler) http.Handler {
	if origin == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Add("Vary", "Origin")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *api) health(w http.ResponseWriter, r *http.Request) {
	if err := a.client.Pool().Ping(r.Context()); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "database unreachable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *api) stats(w http.ResponseWriter, r *http.Request) {
	s, err := a.client.Stats(r.Context())
	if err != nil {
		a.internal(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": s, "at": time.Now().UTC()})
}

var validStatus = map[string]bool{"pending": true, "running": true, "completed": true, "dead": true}

func (a *api) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := goqueue.ListFilter{Queue: q.Get("queue"), Kind: q.Get("kind")}
	if s := q.Get("status"); s != "" {
		if !validStatus[s] {
			writeErr(w, http.StatusBadRequest, "status must be one of pending, running, completed, dead")
			return
		}
		f.Status = goqueue.Status(s)
	}
	var err error
	if f.Limit, err = intParam(q.Get("limit"), 50); err != nil {
		writeErr(w, http.StatusBadRequest, "limit must be a number")
		return
	}
	if f.Offset, err = intParam(q.Get("offset"), 0); err != nil {
		writeErr(w, http.StatusBadRequest, "offset must be a number")
		return
	}
	jobs, err := a.client.ListJobs(r.Context(), f)
	if err != nil {
		a.internal(w, err)
		return
	}
	if jobs == nil {
		jobs = []*goqueue.Job{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

type enqueueRequest struct {
	Kind           string          `json:"kind"`
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	DelaySeconds   int             `json:"delay_seconds"`
	MaxAttempts    int             `json:"max_attempts"`
	IdempotencyKey string          `json:"idempotency_key"`
}

func (a *api) enqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	if req.Kind == "" {
		writeErr(w, http.StatusBadRequest, "kind is required")
		return
	}
	if req.DelaySeconds < 0 {
		writeErr(w, http.StatusBadRequest, "delay_seconds must not be negative")
		return
	}
	var opts []goqueue.EnqueueOption
	if req.Queue != "" {
		opts = append(opts, goqueue.WithQueue(req.Queue))
	}
	if req.Priority != 0 {
		opts = append(opts, goqueue.WithPriority(req.Priority))
	}
	if req.DelaySeconds > 0 {
		opts = append(opts, goqueue.WithDelay(time.Duration(req.DelaySeconds)*time.Second))
	}
	if req.MaxAttempts != 0 {
		opts = append(opts, goqueue.WithMaxAttempts(req.MaxAttempts))
	}
	if req.IdempotencyKey != "" {
		opts = append(opts, goqueue.WithIdempotencyKey(req.IdempotencyKey))
	}
	var payload any
	if len(req.Payload) > 0 {
		payload = req.Payload
	}
	res, err := a.client.Enqueue(r.Context(), req.Kind, payload, opts...)
	if err != nil {
		// Validation errors from the client are the caller's fault.
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	status := http.StatusCreated
	if res.Duplicate {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{"job": res.Job, "duplicate": res.Duplicate})
}

func (a *api) getJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	j, err := a.client.GetJob(r.Context(), id)
	if a.handleErr(w, err) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": j})
}

func (a *api) retryJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	j, err := a.client.RetryJob(r.Context(), id)
	if a.handleErr(w, err) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": j})
}

func (a *api) deleteJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	if a.handleErr(w, a.client.DeleteJob(r.Context(), id)) {
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleErr writes an error response and returns true if err is non-nil.
func (a *api) handleErr(w http.ResponseWriter, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, goqueue.ErrNotFound):
		writeErr(w, http.StatusNotFound, "job not found")
	case errors.Is(err, goqueue.ErrInvalidState):
		writeErr(w, http.StatusConflict, "job is not in a state that allows this action")
	default:
		a.internal(w, err)
	}
	return true
}

func (a *api) internal(w http.ResponseWriter, err error) {
	a.log.Error("admin request failed", "err", err)
	writeErr(w, http.StatusInternalServerError, "internal error")
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeErr(w, http.StatusBadRequest, "id must be a positive integer")
		return 0, false
	}
	return id, true
}

func intParam(s string, def int) (int, error) {
	if s == "" {
		return def, nil
	}
	return strconv.Atoi(s)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
