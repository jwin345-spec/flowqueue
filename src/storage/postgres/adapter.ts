import { toJsonText } from '../../internal/json.js';
import { JOB_STATES, type Job, type JobCounts, type JobState } from '../../types.js';
import type {
  ClaimRequest,
  ClaimedJob,
  EnqueueOutcome,
  FailureUpdate,
  Lease,
  NewJob,
  PruneRequest,
  StorageAdapter,
} from '../adapter.js';
import { SCHEMA_STATEMENTS } from './schema.js';

/**
 * The subset of `pg.Pool` (or `pg.Client`) the adapter needs. A `pg.Pool` is
 * accepted as-is; declaring the shape structurally keeps `pg` an optional,
 * bring-your-own dependency and makes other drivers easy to wrap.
 */
export interface PgQueryable {
  query(text: string, values?: unknown[]): Promise<{ rows: unknown[] }>;
}

export interface PostgresAdapterOptions {
  /** Typically a `pg.Pool`. The adapter never closes it. */
  readonly pool: PgQueryable;
}

interface JobRow {
  id: string | number | bigint;
  queue: string;
  name: string;
  payload: unknown;
  state: JobState;
  priority: number;
  attempts: number;
  max_attempts: number;
  idempotency_key: string | null;
  run_at: Date | string;
  lease_token: string | null;
  lease_expires_at: Date | string | null;
  locked_by: string | null;
  result: unknown;
  last_error: string | null;
  created_at: Date | string;
  updated_at: Date | string;
  finished_at: Date | string | null;
}

const MS = `* interval '1 millisecond'`;

const LEASE_GUARD = `id = $1::bigint AND lease_token = $2::uuid AND state = 'active'`;

const RELEASE_LEASE = `lease_token = NULL, lease_expires_at = NULL, locked_by = NULL, updated_at = now()`;

const SQL = {
  insert: `
    INSERT INTO flowqueue_jobs (queue, name, payload, priority, max_attempts, idempotency_key, run_at)
    VALUES ($1, $2, $3::jsonb, $4, $5, $6, now() + $7::double precision ${MS})
    ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
    RETURNING *`,

  selectByIdempotencyKey: `
    SELECT * FROM flowqueue_jobs WHERE queue = $1 AND idempotency_key = $2`,

  // A single statement, so no explicit transaction is needed: the CTE locks
  // candidate rows and the UPDATE leases them atomically. SKIP LOCKED lets
  // concurrent workers pass over each other's candidates instead of queueing
  // behind them.
  claim: `
    WITH candidates AS (
      SELECT id FROM flowqueue_jobs
      WHERE queue = $1
        AND name = ANY($2::text[])
        AND (
          (state = 'pending' AND run_at <= now())
          OR (state = 'active' AND lease_expires_at <= now())
        )
      ORDER BY priority DESC, run_at ASC, id ASC
      LIMIT $3
      FOR UPDATE SKIP LOCKED
    )
    UPDATE flowqueue_jobs AS j
    SET state = 'active',
        attempts = j.attempts + 1,
        lease_token = gen_random_uuid(),
        lease_expires_at = now() + $4::double precision ${MS},
        locked_by = $5,
        updated_at = now()
    FROM candidates
    WHERE j.id = candidates.id
    RETURNING j.*`,

  renew: `
    UPDATE flowqueue_jobs
    SET lease_expires_at = now() + $3::double precision ${MS}, updated_at = now()
    WHERE ${LEASE_GUARD}
    RETURNING id`,

  complete: `
    UPDATE flowqueue_jobs
    SET state = 'completed', result = $3::jsonb, finished_at = now(), ${RELEASE_LEASE}
    WHERE ${LEASE_GUARD}
    RETURNING *`,

  retry: `
    UPDATE flowqueue_jobs
    SET state = 'pending', last_error = $3, run_at = now() + $4::double precision ${MS}, ${RELEASE_LEASE}
    WHERE ${LEASE_GUARD}
    RETURNING *`,

  deadLetter: `
    UPDATE flowqueue_jobs
    SET state = 'dead', last_error = $3, finished_at = now(), ${RELEASE_LEASE}
    WHERE ${LEASE_GUARD}
    RETURNING *`,

  release: `
    UPDATE flowqueue_jobs
    SET state = 'pending', attempts = GREATEST(attempts - 1, 0), run_at = now(), ${RELEASE_LEASE}
    WHERE ${LEASE_GUARD}
    RETURNING *`,

  getJob: `SELECT * FROM flowqueue_jobs WHERE id = $1::bigint`,

  countByState: `
    SELECT state, count(*)::integer AS count
    FROM flowqueue_jobs
    WHERE queue = $1
    GROUP BY state`,

  // SKIP LOCKED lets overlapping prune runs (say, the same cron on two hosts)
  // delete different rows instead of blocking on each other.
  prune: `
    WITH expired AS (
      SELECT id FROM flowqueue_jobs
      WHERE queue = $1
        AND state = ANY($2::text[])
        AND finished_at <= now() - $3::double precision ${MS}
      ORDER BY finished_at ASC, id ASC
      LIMIT $4
      FOR UPDATE SKIP LOCKED
    )
    DELETE FROM flowqueue_jobs AS j
    USING expired
    WHERE j.id = expired.id
    RETURNING j.id`,
} as const;

const MAX_ENQUEUE_ROUNDS = 3;

/**
 * PostgreSQL adapter built on `SELECT ... FOR UPDATE SKIP LOCKED`.
 *
 * All timestamps are computed by the database (`now()`), so worker clock skew
 * cannot cause premature lease expiry or early execution of delayed jobs.
 */
export class PostgresAdapter implements StorageAdapter {
  readonly #pool: PgQueryable;

  constructor(options: PostgresAdapterOptions) {
    this.#pool = options.pool;
  }

  /** Creates the table and indexes if they do not exist. Safe to run repeatedly. */
  async migrate(): Promise<void> {
    for (const statement of SCHEMA_STATEMENTS) {
      await this.#pool.query(statement);
    }
  }

  async enqueue(input: NewJob): Promise<EnqueueOutcome> {
    // A conflicting insert followed by a lookup can race with deletion of the
    // existing row, so retry the pair a bounded number of times.
    for (let round = 0; round < MAX_ENQUEUE_ROUNDS; round++) {
      const inserted = await this.#rows(SQL.insert, [
        input.queue,
        input.name,
        toJsonText(input.payload),
        input.priority,
        input.maxAttempts,
        input.idempotencyKey,
        input.delayMs,
      ]);
      const created = inserted[0];
      if (created) return { job: toJob(created), created: true };

      const existing = await this.#rows(SQL.selectByIdempotencyKey, [
        input.queue,
        input.idempotencyKey,
      ]);
      if (existing[0]) return { job: toJob(existing[0]), created: false };
    }
    throw new Error(
      `Could not enqueue job with idempotency key "${String(input.idempotencyKey)}" after ${MAX_ENQUEUE_ROUNDS} attempts`,
    );
  }

  async claim(request: ClaimRequest): Promise<ClaimedJob[]> {
    if (request.limit < 1 || request.names.length === 0) return [];
    const rows = await this.#rows(SQL.claim, [
      request.queue,
      [...request.names],
      request.limit,
      request.leaseMs,
      request.workerId,
    ]);
    return rows
      .map((row): ClaimedJob => ({ ...toJob(row), leaseToken: String(row.lease_token) }))
      .sort(
        (a, b) =>
          b.priority - a.priority ||
          a.runAt.getTime() - b.runAt.getTime() ||
          compareIds(a.id, b.id),
      );
  }

  async renewLease(lease: Lease, leaseMs: number): Promise<boolean> {
    if (!isBigintId(lease.jobId)) return false;
    const rows = await this.#rows(SQL.renew, [lease.jobId, lease.token, leaseMs]);
    return rows.length > 0;
  }

  complete(lease: Lease, result: unknown): Promise<Job | null> {
    return this.#settle(SQL.complete, lease, [toJsonText(result)]);
  }

  fail(lease: Lease, update: FailureUpdate): Promise<Job | null> {
    return update.retryInMs === null
      ? this.#settle(SQL.deadLetter, lease, [update.error])
      : this.#settle(SQL.retry, lease, [update.error, update.retryInMs]);
  }

  release(lease: Lease): Promise<Job | null> {
    return this.#settle(SQL.release, lease, []);
  }

  async getJob(id: string): Promise<Job | null> {
    if (!isBigintId(id)) return null;
    const rows = await this.#rows(SQL.getJob, [id]);
    return rows[0] ? toJob(rows[0]) : null;
  }

  async countByState(queue: string): Promise<JobCounts> {
    const { rows } = await this.#pool.query(SQL.countByState, [queue]);
    const counts = Object.fromEntries(JOB_STATES.map((state) => [state, 0])) as JobCounts;
    for (const row of rows as { state: JobState; count: number }[]) {
      counts[row.state] = row.count;
    }
    return counts;
  }

  async prune(request: PruneRequest): Promise<number> {
    const rows = await this.#rows(SQL.prune, [
      request.queue,
      [...request.states],
      request.olderThanMs,
      request.limit,
    ]);
    return rows.length;
  }

  async #settle(sql: string, lease: Lease, extra: unknown[]): Promise<Job | null> {
    if (!isBigintId(lease.jobId)) return null;
    const rows = await this.#rows(sql, [lease.jobId, lease.token, ...extra]);
    return rows[0] ? toJob(rows[0]) : null;
  }

  async #rows(sql: string, values: unknown[]): Promise<JobRow[]> {
    const { rows } = await this.#pool.query(sql, values);
    return rows as JobRow[];
  }
}

function isBigintId(id: string): boolean {
  return /^\d{1,19}$/.test(id);
}

function compareIds(a: string, b: string): number {
  return a.length - b.length || (a < b ? -1 : a > b ? 1 : 0);
}

function toDate(value: Date | string): Date {
  return value instanceof Date ? value : new Date(value);
}

function toNullableDate(value: Date | string | null): Date | null {
  return value === null ? null : toDate(value);
}

function toJob(row: JobRow): Job {
  return {
    id: String(row.id),
    queue: row.queue,
    name: row.name,
    payload: row.payload,
    state: row.state,
    priority: row.priority,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    idempotencyKey: row.idempotency_key,
    runAt: toDate(row.run_at),
    leaseExpiresAt: toNullableDate(row.lease_expires_at),
    lockedBy: row.locked_by,
    result: row.result ?? null,
    lastError: row.last_error,
    createdAt: toDate(row.created_at),
    updatedAt: toDate(row.updated_at),
    finishedAt: toNullableDate(row.finished_at),
  };
}
