/**
 * Schema statements for the PostgreSQL adapter. The files in `migrations/` are
 * the same SQL for teams that manage migrations with their own tooling; a test
 * keeps the two in sync.
 *
 * Requires PostgreSQL 13+ (`gen_random_uuid()` is built in from 13 onwards).
 */
export const SCHEMA_STATEMENTS: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS flowqueue_jobs (
  id               BIGSERIAL PRIMARY KEY,
  queue            TEXT        NOT NULL,
  name             TEXT        NOT NULL,
  payload          JSONB       NOT NULL DEFAULT 'null'::jsonb,
  state            TEXT        NOT NULL DEFAULT 'pending'
                   CHECK (state IN ('pending', 'active', 'completed', 'dead')),
  priority         INTEGER     NOT NULL DEFAULT 0,
  attempts         INTEGER     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts     INTEGER     NOT NULL CHECK (max_attempts > 0),
  idempotency_key  TEXT,
  run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  lease_token      UUID,
  lease_expires_at TIMESTAMPTZ,
  locked_by        TEXT,
  result           JSONB,
  last_error       TEXT,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  finished_at      TIMESTAMPTZ
)`,
  `CREATE UNIQUE INDEX IF NOT EXISTS flowqueue_jobs_idempotency_idx
  ON flowqueue_jobs (queue, idempotency_key)
  WHERE idempotency_key IS NOT NULL`,
  `CREATE INDEX IF NOT EXISTS flowqueue_jobs_ready_idx
  ON flowqueue_jobs (queue, priority DESC, run_at, id)
  WHERE state = 'pending'`,
  `CREATE INDEX IF NOT EXISTS flowqueue_jobs_lease_idx
  ON flowqueue_jobs (queue, lease_expires_at)
  WHERE state = 'active'`,
  `CREATE INDEX IF NOT EXISTS flowqueue_jobs_finished_idx
  ON flowqueue_jobs (queue, finished_at, id)
  WHERE finished_at IS NOT NULL`,
];

/** The schema as a single script, identical to the files in `migrations/` in order. */
export const SCHEMA_SQL = `${SCHEMA_STATEMENTS.join(';\n\n')};\n`;
