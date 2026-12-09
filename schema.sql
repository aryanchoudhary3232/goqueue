-- goqueue schema. Applied by goqueue.Migrate; safe to run more than once.

CREATE TABLE IF NOT EXISTS goqueue_jobs (
    id              BIGSERIAL PRIMARY KEY,
    queue           TEXT        NOT NULL DEFAULT 'default',
    kind            TEXT        NOT NULL,
    payload         JSONB       NOT NULL DEFAULT '{}',
    status          TEXT        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'running', 'completed', 'dead')),
    priority        INT         NOT NULL DEFAULT 0,
    attempts        INT         NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    run_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_by       TEXT,
    locked_at       TIMESTAMPTZ,
    last_error      TEXT,
    idempotency_key TEXT UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at    TIMESTAMPTZ
);

-- Fetch path: workers only ever look at pending jobs, so a partial index keeps
-- the claim query fast no matter how many completed jobs pile up.
CREATE INDEX IF NOT EXISTS goqueue_jobs_fetch_idx
    ON goqueue_jobs (queue, priority DESC, run_at, id)
    WHERE status = 'pending';

-- Rescue path: find running jobs whose lock has gone stale.
CREATE INDEX IF NOT EXISTS goqueue_jobs_running_idx
    ON goqueue_jobs (locked_at)
    WHERE status = 'running';

-- Dashboard / admin listing.
CREATE INDEX IF NOT EXISTS goqueue_jobs_status_idx
    ON goqueue_jobs (status, queue, id DESC);
