CREATE TYPE job_state AS ENUM ('pending', 'running', 'succeeded', 'cancelled', 'dead');

CREATE TABLE queues (
    name       text PRIMARY KEY,
    paused     boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE jobs (
    id               bigserial PRIMARY KEY,
    queue            text NOT NULL REFERENCES queues (name),
    kind             text NOT NULL,
    payload          jsonb NOT NULL DEFAULT '{}',
    priority         smallint NOT NULL DEFAULT 0,
    state            job_state NOT NULL DEFAULT 'pending',
    attempts         integer NOT NULL DEFAULT 0,
    max_attempts     integer NOT NULL DEFAULT 25,
    unique_key       text,
    run_at           timestamptz NOT NULL DEFAULT now(),
    lease_owner      text,
    lease_expires_at timestamptz,
    last_error       text,
    errors           jsonb NOT NULL DEFAULT '[]',
    result           jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    started_at       timestamptz,
    finished_at      timestamptz
);

-- Dequeue path: only pending rows, in the exact ORDER BY the dequeue query uses.
CREATE INDEX jobs_dequeue_idx ON jobs (queue, priority DESC, run_at, id) WHERE state = 'pending';

-- Lease reclaim scans only running rows.
CREATE INDEX jobs_lease_idx ON jobs (lease_expires_at) WHERE state = 'running';

-- Dedup applies only while a job is still active, so a key can be reused once
-- the previous job finishes.
CREATE UNIQUE INDEX jobs_unique_active_idx ON jobs (queue, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('pending', 'running');

CREATE INDEX jobs_queue_state_idx ON jobs (queue, state, id DESC);

-- Retention pruning of finished jobs.
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE state IN ('succeeded', 'cancelled', 'dead');
