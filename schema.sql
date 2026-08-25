CREATE TABLE pgq_jobs (
    id           bigserial PRIMARY KEY,
    queue        text        NOT NULL DEFAULT 'default',
    kind         text        NOT NULL,
    payload      jsonb       NOT NULL DEFAULT '{}',
    status       text        NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending','running','succeeded','failed','dead')),
    attempt      integer     NOT NULL DEFAULT 0,
    max_attempts integer     NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    run_at       timestamptz NOT NULL DEFAULT now(),
    locked_at    timestamptz,
    locked_by    text,
    last_error   text,
    unique_key   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz
);

CREATE INDEX pgq_jobs_fetch_idx
    ON pgq_jobs (queue, run_at, id) WHERE status = 'pending';

CREATE UNIQUE INDEX pgq_jobs_unique_key_idx
    ON pgq_jobs (unique_key) WHERE unique_key IS NOT NULL AND status IN ('pending','running');

CREATE INDEX pgq_jobs_rescue_idx
    ON pgq_jobs (locked_at) WHERE status = 'running';
