import type { FinishedJobState, Job, JobCounts } from '../types.js';

export interface NewJob {
  readonly queue: string;
  readonly name: string;
  /** Must be JSON-serialisable. `undefined` is stored as `null`. */
  readonly payload: unknown;
  readonly priority: number;
  readonly maxAttempts: number;
  /** Delay relative to the storage clock. */
  readonly delayMs: number;
  readonly idempotencyKey: string | null;
}

export interface EnqueueOutcome {
  readonly job: Job;
  /** `false` when an existing job with the same idempotency key was returned instead. */
  readonly created: boolean;
}

export interface ClaimRequest {
  readonly queue: string;
  /** Only jobs with one of these names are claimed. */
  readonly names: readonly string[];
  readonly limit: number;
  readonly leaseMs: number;
  readonly workerId: string;
}

/** A job leased to a worker. The token fences writes from stale lease holders. */
export interface ClaimedJob extends Job {
  readonly leaseToken: string;
}

export interface Lease {
  readonly jobId: string;
  readonly token: string;
}

export interface FailureUpdate {
  readonly error: string;
  /** Delay before the job becomes claimable again, or `null` to dead-letter it. */
  readonly retryInMs: number | null;
}

export interface PruneRequest {
  readonly queue: string;
  readonly states: readonly FinishedJobState[];
  /** Only jobs that finished at least this long ago are deleted. */
  readonly olderThanMs: number;
  /** Maximum number of jobs to delete in this call. */
  readonly limit: number;
}

/**
 * Persistence contract used by `Queue` and `Worker`.
 *
 * Implementations must uphold these invariants, which the shared conformance
 * suite verifies:
 *
 * 1. `claim` is atomic: a job is handed to at most one caller per lease. It
 *    selects jobs that are `pending` with `runAt <= now`, or `active` with an
 *    expired lease, ordered by priority (desc), `runAt`, then insertion order.
 *    Claiming increments `attempts` and issues a fresh lease token.
 * 2. `renewLease`, `complete`, `fail` and `release` only take effect while the
 *    job is `active` and the supplied token matches; otherwise they report the
 *    lease as lost (`false` / `null`) and change nothing.
 * 3. Enqueueing with an idempotency key that already exists in the same queue
 *    returns the existing job with `created: false`.
 * 4. Durations are interpreted against the storage's own clock, so workers with
 *    skewed clocks still agree on when leases and delays expire.
 * 5. `prune` only deletes finished jobs, oldest `finishedAt` first, and frees
 *    their idempotency keys.
 */
export interface StorageAdapter {
  enqueue(job: NewJob): Promise<EnqueueOutcome>;
  claim(request: ClaimRequest): Promise<ClaimedJob[]>;
  /** Extends the lease to `now + leaseMs`. Returns `false` if the lease is no longer held. */
  renewLease(lease: Lease, leaseMs: number): Promise<boolean>;
  /** Marks the job completed. Returns `null` if the lease is no longer held. */
  complete(lease: Lease, result: unknown): Promise<Job | null>;
  /** Records a failed attempt and either reschedules or dead-letters the job. */
  fail(lease: Lease, update: FailureUpdate): Promise<Job | null>;
  /**
   * Returns the job to `pending` immediately without consuming an attempt.
   * Used when a worker gives up a job it did not finish, e.g. on shutdown.
   */
  release(lease: Lease): Promise<Job | null>;
  getJob(id: string): Promise<Job | null>;
  countByState(queue: string): Promise<JobCounts>;
  /** Permanently deletes finished jobs. Returns the number deleted. */
  prune(request: PruneRequest): Promise<number>;
}
