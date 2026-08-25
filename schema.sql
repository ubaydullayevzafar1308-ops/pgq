CREATE TABLE IF NOT EXISTS pgq_jobs (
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

CREATE INDEX IF NOT EXISTS pgq_jobs_fetch_idx
    ON pgq_jobs (queue, run_at, id) WHERE status = 'pending';

CREATE UNIQUE INDEX IF NOT EXISTS pgq_jobs_unique_key_idx
    ON pgq_jobs (unique_key) WHERE unique_key IS NOT NULL AND status IN ('pending','running');

CREATE INDEX IF NOT EXISTS pgq_jobs_rescue_idx
    ON pgq_jobs (locked_at) WHERE status = 'running';

CREATE OR REPLACE FUNCTION pgq_notify_job() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('pgq_jobs', NEW.queue);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER pgq_jobs_notify
    AFTER INSERT ON pgq_jobs
    FOR EACH ROW EXECUTE FUNCTION pgq_notify_job();
