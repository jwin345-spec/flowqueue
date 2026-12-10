import { TypedEmitter, type QueueEvents } from './events.js';
import {
  assertInteger,
  assertNonEmptyString,
  assertNonNegative,
  assertPositiveInteger,
} from './internal/validate.js';
import type { JobDefinition } from './job.js';
import { createMetricsRecorder, type MetricsHook, type MetricsRecorder } from './metrics.js';
import type { StorageAdapter } from './storage/adapter.js';
import type { FinishedJobState, Job, JobCounts } from './types.js';

export const DEFAULT_MAX_ATTEMPTS = 3;
export const DEFAULT_PRUNE_LIMIT = 1_000;
const PRUNABLE_STATES: ReadonlySet<string> = new Set(['completed', 'dead']);

export interface QueueOptions {
  readonly name: string;
  readonly storage: StorageAdapter;
  /** Used when neither the enqueue call nor the job definition sets `maxAttempts`. */
  readonly defaultMaxAttempts?: number;
  readonly metrics?: MetricsHook;
}

export interface EnqueueOptions {
  /** Delay before the job becomes claimable. Defaults to 0. */
  readonly delayMs?: number;
  /** Higher runs first. Defaults to the job definition's priority, then 0. */
  readonly priority?: number;
  /**
   * Deduplicates enqueues within this queue: if a job with the same key exists
   * (in any state), it is returned instead of creating a new one.
   */
  readonly idempotencyKey?: string;
  readonly maxAttempts?: number;
}

export interface EnqueueResult<Payload, Result> {
  readonly job: Job<Payload, Result>;
  /** `false` when the idempotency key matched an existing job. */
  readonly created: boolean;
}

export interface PruneOptions {
  /** Only delete jobs that finished at least this long ago. */
  readonly olderThanMs: number;
  /** Defaults to `['completed']`, so dead jobs are kept for inspection. */
  readonly states?: readonly FinishedJobState[];
  /** Maximum number of jobs to delete in one call. Defaults to 1000. */
  readonly limit?: number;
}

/** Producer side of a named queue. */
export class Queue extends TypedEmitter<QueueEvents> {
  readonly name: string;
  readonly #storage: StorageAdapter;
  readonly #defaultMaxAttempts: number;
  readonly #metrics: MetricsRecorder;

  constructor(options: QueueOptions) {
    super();
    assertNonEmptyString('name', options.name);
    this.name = options.name;
    this.#storage = options.storage;
    this.#defaultMaxAttempts = options.defaultMaxAttempts ?? DEFAULT_MAX_ATTEMPTS;
    assertPositiveInteger('defaultMaxAttempts', this.#defaultMaxAttempts);
    this.#metrics = createMetricsRecorder(options.metrics, (error) => {
      this.emit('error', error);
    });
  }

  async enqueue<Payload, Result>(
    definition: JobDefinition<Payload, Result>,
    payload: Payload,
    options: EnqueueOptions = {},
  ): Promise<EnqueueResult<Payload, Result>> {
    const delayMs = options.delayMs ?? 0;
    const priority = options.priority ?? definition.options.priority ?? 0;
    const maxAttempts =
      options.maxAttempts ?? definition.options.maxAttempts ?? this.#defaultMaxAttempts;
    const idempotencyKey = options.idempotencyKey ?? null;

    assertNonNegative('delayMs', delayMs);
    assertInteger('priority', priority);
    assertPositiveInteger('maxAttempts', maxAttempts);
    if (idempotencyKey !== null) assertNonEmptyString('idempotencyKey', idempotencyKey);

    const { job, created } = await this.#storage.enqueue({
      queue: this.name,
      name: definition.name,
      payload,
      priority,
      maxAttempts,
      delayMs,
      idempotencyKey,
    });

    const tags = { queue: this.name, job: definition.name };
    if (created) {
      this.#metrics.increment('jobs.enqueued', tags);
      this.emit('enqueued', { job });
    } else {
      this.#metrics.increment('jobs.deduplicated', tags);
    }
    return { job: job as Job<Payload, Result>, created };
  }

  /**
   * Fetches a job by id, typed by its definition. Returns `null` if the job
   * does not exist or belongs to another queue or job type.
   */
  async getJob<Payload, Result>(
    definition: JobDefinition<Payload, Result>,
    id: string,
  ): Promise<Job<Payload, Result> | null> {
    const job = await this.#storage.getJob(id);
    if (job?.queue !== this.name || job.name !== definition.name) return null;
    return job as Job<Payload, Result>;
  }

  counts(): Promise<JobCounts> {
    return this.#storage.countByState(this.name);
  }

  /**
   * Permanently deletes old finished jobs from this queue, oldest first, and
   * returns how many were deleted. Idempotency keys of deleted jobs become
   * reusable.
   *
   * Each call deletes at most `limit` jobs to keep transactions short; call
   * again while the return value equals `limit` to clear a backlog.
   */
  async prune(options: PruneOptions): Promise<number> {
    const { olderThanMs, states = ['completed'], limit = DEFAULT_PRUNE_LIMIT } = options;

    assertNonNegative('olderThanMs', olderThanMs);
    assertPositiveInteger('limit', limit);
    // Checked at runtime too: untyped callers must not be able to delete live jobs.
    if (states.length === 0 || !states.every((state) => PRUNABLE_STATES.has(state))) {
      throw new TypeError("states must be a non-empty list of 'completed' and/or 'dead'");
    }

    return this.#storage.prune({ queue: this.name, states, olderThanMs, limit });
  }
}
