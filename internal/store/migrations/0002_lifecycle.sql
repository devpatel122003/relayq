-- 0002: explicit lifecycle states, fencing columns, attempt history,
-- audit events, recurring schedules and worker heartbeats.
-- Stop old workers before applying: columns are renamed.

DROP TRIGGER IF EXISTS state ON jobs;
DROP FUNCTION IF EXISTS log_state();

ALTER TABLE jobs RENAME COLUMN available TO run_at;
ALTER TABLE jobs RENAME COLUMN cap TO max_attempts;
ALTER TABLE jobs RENAME COLUMN token TO lease_token;
ALTER TABLE jobs RENAME COLUMN expiry TO lease_expires_at;
ALTER TABLE jobs RENAME COLUMN created TO created_at;

UPDATE jobs SET run_at = coalesce(run_at, created_at, now()), attempts = coalesce(attempts, 0),
  max_attempts = coalesce(max_attempts, 3), created_at = coalesce(created_at, now());
ALTER TABLE jobs
  ALTER COLUMN run_at SET NOT NULL,
  ALTER COLUMN attempts SET NOT NULL,
  ALTER COLUMN max_attempts SET NOT NULL,
  ALTER COLUMN created_at SET NOT NULL,
  ADD COLUMN attempt_seq int NOT NULL DEFAULT 0,
  ADD COLUMN priority int NOT NULL DEFAULT 0,
  ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false,
  ADD COLUMN progress jsonb,
  ADD COLUMN worker_id text,
  ADD COLUMN heartbeat_at timestamptz,
  ADD COLUMN started_at timestamptz,
  ADD COLUMN finished_at timestamptz,
  ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now(),
  ADD COLUMN redrive_count int NOT NULL DEFAULT 0,
  ADD COLUMN schedule_name text;

-- attempt_seq never resets (it numbers attempt rows); attempts resets on redrive
-- and is what max_attempts caps.
UPDATE jobs SET attempt_seq = attempts;
UPDATE jobs SET status = 'succeeded', finished_at = coalesce(finished_at, now()) WHERE status = 'completed';
UPDATE jobs SET status = 'scheduled' WHERE status = 'ready' AND run_at > now();
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
  CHECK (status IN ('ready', 'scheduled', 'running', 'succeeded', 'dead', 'cancelled'));
ALTER TABLE jobs ADD CONSTRAINT jobs_max_attempts_check CHECK (max_attempts BETWEEN 1 AND 100);

DROP INDEX IF EXISTS due;
DROP INDEX IF EXISTS expired;
-- Claim: one queue, highest priority, earliest due, stable id.
CREATE INDEX jobs_claim ON jobs (queue, priority DESC, run_at, id) WHERE status IN ('ready', 'scheduled');
-- Fair claim: one queue, earliest due regardless of priority.
CREATE INDEX jobs_claim_fair ON jobs (queue, run_at, id) WHERE status IN ('ready', 'scheduled');
-- Reaper: expired leases.
CREATE INDEX jobs_lease ON jobs (lease_expires_at) WHERE status = 'running';
-- Dead-letter and status listings.
CREATE INDEX jobs_status_queue ON jobs (status, queue, id);

CREATE TABLE job_attempts (
  job_id bigint NOT NULL REFERENCES jobs ON DELETE CASCADE,
  attempt int NOT NULL,
  worker_id text,
  lease_token uuid,
  eligible_at timestamptz NOT NULL,
  started_at timestamptz NOT NULL,
  finished_at timestamptz,
  outcome text CHECK (outcome IN ('succeeded', 'failed', 'expired', 'cancelled', 'released')),
  error text,
  PRIMARY KEY (job_id, attempt)
);
CREATE INDEX job_attempts_started ON job_attempts (started_at);

CREATE TABLE job_events (
  id bigserial PRIMARY KEY,
  job_id bigint NOT NULL REFERENCES jobs ON DELETE CASCADE,
  attempt int,
  at timestamptz NOT NULL DEFAULT clock_timestamp(),
  kind text NOT NULL,
  detail jsonb
);
CREATE INDEX job_events_job ON job_events (job_id, id);

-- Keep the old trigger history as events, then drop it.
INSERT INTO job_events (job_id, at, kind, detail)
SELECT job, coalesce(at, now()), CASE event WHEN 'completed' THEN 'succeeded' ELSE event END,
       '{"migrated_from": "history"}'::jsonb
FROM history WHERE job IS NOT NULL;
DROP TABLE history;

ALTER TABLE receipts
  ADD COLUMN job_id bigint,
  ADD COLUMN attempt int,
  ADD COLUMN created_at timestamptz NOT NULL DEFAULT now();

CREATE TABLE schedules (
  name text PRIMARY KEY,
  queue text NOT NULL,
  payload jsonb NOT NULL,
  interval_seconds int NOT NULL CHECK (interval_seconds > 0),
  next_run_at timestamptz NOT NULL,
  missed_policy text NOT NULL DEFAULT 'skip' CHECK (missed_policy IN ('skip', 'catch_up')),
  max_catch_up int NOT NULL DEFAULT 100 CHECK (max_catch_up BETWEEN 1 AND 1000),
  priority int NOT NULL DEFAULT 0,
  max_attempts int NOT NULL DEFAULT 3,
  enabled boolean NOT NULL DEFAULT true,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX schedules_due ON schedules (next_run_at) WHERE enabled;

CREATE TABLE workers (
  id text PRIMARY KEY,
  hostname text NOT NULL,
  pid int NOT NULL,
  queues text[] NOT NULL,
  concurrency int NOT NULL,
  in_flight int NOT NULL DEFAULT 0,
  stopping boolean NOT NULL DEFAULT false,
  started_at timestamptz NOT NULL DEFAULT now(),
  heartbeat_at timestamptz NOT NULL DEFAULT now()
);
