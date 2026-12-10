import { randomUUID } from 'node:crypto';
import { toJsonValue } from '../internal/json.js';
import type { Job, JobCounts, JobState } from '../types.js';
import type {
  ClaimRequest,
  ClaimedJob,
  EnqueueOutcome,
  FailureUpdate,
  Lease,
  NewJob,
  PruneRequest,
  StorageAdapter,
} from './adapter.js';

type Mutable<T> = { -readonly [K in keyof T]: T[K] };

interface StoredJob extends Mutable<Job> {
  seq: number;
  leaseToken: string | null;
}

/**
 * Process-local adapter for tests, prototypes and single-process tools.
 *
 * Jobs do not survive a restart. All operations complete synchronously behind
 * a promise, so `claim` is trivially atomic within the process. Records are
 * copied on the way in and out; callers can never mutate stored state.
 */
export class MemoryAdapter implements StorageAdapter {
  readonly #jobs = new Map<string, StoredJob>();
  readonly #idempotency = new Map<string, string>();
  #seq = 0;

  enqueue(input: NewJob): Promise<EnqueueOutcome> {
    if (input.idempotencyKey !== null) {
      const existingId = this.#idempotency.get(idempotencyIndex(input.queue, input.idempotencyKey));
      const existing = existingId === undefined ? undefined : this.#jobs.get(existingId);
      if (existing) return Promise.resolve({ job: toJob(existing), created: false });
    }

    const now = Date.now();
    const seq = ++this.#seq;
    const stored: StoredJob = {
      seq,
      id: String(seq),
      queue: input.queue,
      name: input.name,
      payload: toJsonValue(input.payload),
      state: 'pending',
      priority: input.priority,
      attempts: 0,
      maxAttempts: input.maxAttempts,
      idempotencyKey: input.idempotencyKey,
      runAt: new Date(now + input.delayMs),
      leaseExpiresAt: null,
      lockedBy: null,
      leaseToken: null,
      result: null,
      lastError: null,
      createdAt: new Date(now),
      updatedAt: new Date(now),
      finishedAt: null,
    };
    this.#jobs.set(stored.id, stored);
    if (input.idempotencyKey !== null) {
      this.#idempotency.set(idempotencyIndex(input.queue, input.idempotencyKey), stored.id);
    }
    return Promise.resolve({ job: toJob(stored), created: true });
  }

  claim(request: ClaimRequest): Promise<ClaimedJob[]> {
    const now = Date.now();
    const names = new Set(request.names);
    const candidates = [...this.#jobs.values()]
      .filter(
        (job) =>
          job.queue === request.queue &&
          names.has(job.name) &&
          ((job.state === 'pending' && job.runAt.getTime() <= now) ||
            (job.state === 'active' &&
              job.leaseExpiresAt !== null &&
              job.leaseExpiresAt.getTime() <= now)),
      )
      .sort(compareForClaim)
      .slice(0, request.limit);

    const claimed = candidates.map((job): ClaimedJob => {
      const leaseToken = randomUUID();
      job.state = 'active';
      job.attempts += 1;
      job.leaseToken = leaseToken;
      job.leaseExpiresAt = new Date(now + request.leaseMs);
      job.lockedBy = request.workerId;
      job.updatedAt = new Date(now);
      return { ...toJob(job), leaseToken };
    });
    return Promise.resolve(claimed);
  }

  renewLease(lease: Lease, leaseMs: number): Promise<boolean> {
    const job = this.#leased(lease);
    if (!job) return Promise.resolve(false);
    const now = Date.now();
    job.leaseExpiresAt = new Date(now + leaseMs);
    job.updatedAt = new Date(now);
    return Promise.resolve(true);
  }

  complete(lease: Lease, result: unknown): Promise<Job | null> {
    return this.#settle(lease, (job, now) => {
      job.state = 'completed';
      job.result = toJsonValue(result);
      job.finishedAt = now;
    });
  }

  fail(lease: Lease, update: FailureUpdate): Promise<Job | null> {
    return this.#settle(lease, (job, now) => {
      job.lastError = update.error;
      if (update.retryInMs === null) {
        job.state = 'dead';
        job.finishedAt = now;
      } else {
        job.state = 'pending';
        job.runAt = new Date(now.getTime() + update.retryInMs);
      }
    });
  }

  release(lease: Lease): Promise<Job | null> {
    return this.#settle(lease, (job, now) => {
      job.state = 'pending';
      job.attempts = Math.max(0, job.attempts - 1);
      job.runAt = now;
    });
  }

  getJob(id: string): Promise<Job | null> {
    const job = this.#jobs.get(id);
    return Promise.resolve(job ? toJob(job) : null);
  }

  countByState(queue: string): Promise<JobCounts> {
    const counts: Record<JobState, number> = { pending: 0, active: 0, completed: 0, dead: 0 };
    for (const job of this.#jobs.values()) {
      if (job.queue === queue) counts[job.state] += 1;
    }
    return Promise.resolve(counts);
  }

  prune(request: PruneRequest): Promise<number> {
    const cutoff = Date.now() - request.olderThanMs;
    const states = new Set<JobState>(request.states);
    const expired = [...this.#jobs.values()]
      .filter(
        (job) =>
          job.queue === request.queue &&
          states.has(job.state) &&
          job.finishedAt !== null &&
          job.finishedAt.getTime() <= cutoff,
      )
      .sort(compareForPrune)
      .slice(0, request.limit);

    for (const job of expired) {
      this.#jobs.delete(job.id);
      if (job.idempotencyKey !== null) {
        this.#idempotency.delete(idempotencyIndex(job.queue, job.idempotencyKey));
      }
    }
    return Promise.resolve(expired.length);
  }

  /** Removes all jobs. Intended for tests. */
  clear(): void {
    this.#jobs.clear();
    this.#idempotency.clear();
  }

  #leased(lease: Lease): StoredJob | undefined {
    const job = this.#jobs.get(lease.jobId);
    return job?.state === 'active' && job.leaseToken === lease.token ? job : undefined;
  }

  #settle(lease: Lease, apply: (job: StoredJob, now: Date) => void): Promise<Job | null> {
    const job = this.#leased(lease);
    if (!job) return Promise.resolve(null);
    const now = new Date();
    apply(job, now);
    job.leaseToken = null;
    job.leaseExpiresAt = null;
    job.lockedBy = null;
    job.updatedAt = now;
    return Promise.resolve(toJob(job));
  }
}

function idempotencyIndex(queue: string, key: string): string {
  return JSON.stringify([queue, key]);
}

function compareForClaim(a: StoredJob, b: StoredJob): number {
  return b.priority - a.priority || a.runAt.getTime() - b.runAt.getTime() || a.seq - b.seq;
}

function compareForPrune(a: StoredJob, b: StoredJob): number {
  return (a.finishedAt?.getTime() ?? 0) - (b.finishedAt?.getTime() ?? 0) || a.seq - b.seq;
}

function toJob(stored: StoredJob): Job {
  const { seq: _seq, leaseToken: _leaseToken, ...job } = stored;
  return structuredClone(job);
}
