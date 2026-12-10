/**
 * Lifecycle states persisted by storage adapters.
 *
 * - `pending`: waiting to run (possibly scheduled in the future via `runAt`).
 * - `active`: leased by a worker until `leaseExpiresAt`.
 * - `completed`: handler succeeded; `result` holds its return value.
 * - `dead`: retries exhausted or failure was unrecoverable; kept for inspection.
 */
export type JobState = 'pending' | 'active' | 'completed' | 'dead';

export const JOB_STATES: readonly JobState[] = ['pending', 'active', 'completed', 'dead'];

/** A persisted job as returned by a storage adapter. */
export interface Job<Payload = unknown, Result = unknown> {
  readonly id: string;
  readonly queue: string;
  readonly name: string;
  readonly payload: Payload;
  readonly state: JobState;
  /** Higher values are claimed first. */
  readonly priority: number;
  /** Number of times the job has been claimed, including the current attempt. */
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly idempotencyKey: string | null;
  /** Earliest time the job may be claimed. */
  readonly runAt: Date;
  readonly leaseExpiresAt: Date | null;
  readonly lockedBy: string | null;
  readonly result: Result | null;
  readonly lastError: string | null;
  readonly createdAt: Date;
  readonly updatedAt: Date;
  /** Set when the job reaches a terminal state (`completed` or `dead`). */
  readonly finishedAt: Date | null;
}

export type JobCounts = Record<JobState, number>;

/** Terminal states. Only jobs in one of these can be pruned. */
export type FinishedJobState = Extract<JobState, 'completed' | 'dead'>;
