import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { performance } from 'node:perf_hooks';
import { resolveBackoff, type Backoff, type BackoffFunction } from './backoff.js';
import {
  JobTimeoutError,
  LeaseLostError,
  StalledJobError,
  UnrecoverableError,
  WorkerShutdownError,
  formatError,
} from './errors.js';
import { TypedEmitter, type WorkerEvents } from './events.js';
import {
  assertNonEmptyString,
  assertNonNegative,
  assertPositive,
  assertPositiveInteger,
} from './internal/validate.js';
import type { JobContext, JobDefinition, JobHandler } from './job.js';
import {
  createMetricsRecorder,
  type MetricTags,
  type MetricsHook,
  type MetricsRecorder,
} from './metrics.js';
import type { ClaimedJob, Lease, StorageAdapter } from './storage/adapter.js';
import type { Job } from './types.js';

export interface WorkerOptions {
  /** Name of the queue to consume. */
  readonly queue: string;
  readonly storage: StorageAdapter;
  /** Maximum number of jobs processed at once. Defaults to 1. */
  readonly concurrency?: number;
  /**
   * How long a claimed job stays reserved without renewal. The worker renews
   * at a third of this interval while the handler runs; if the process dies,
   * the job becomes claimable again once the lease lapses. Defaults to 30s.
   */
  readonly leaseMs?: number;
  /** Delay between polls when the queue is empty. Defaults to 1s. */
  readonly pollIntervalMs?: number;
  /** Default per-attempt timeout. Job definitions may override it. */
  readonly timeoutMs?: number;
  /** Default retry delay policy. Job definitions may override it. */
  readonly backoff?: Backoff;
  /**
   * How long shutdown waits for in-flight jobs before aborting them and
   * releasing their leases. Waits indefinitely when omitted.
   */
  readonly shutdownTimeoutMs?: number;
  /** Recorded on claimed jobs as `lockedBy`. Defaults to `host:pid:random`. */
  readonly workerId?: string;
  readonly metrics?: MetricsHook;
}

export interface RunOptions {
  /** Aborting the signal starts a graceful shutdown. */
  readonly signal?: AbortSignal;
}

interface Registration {
  readonly definition: JobDefinition<unknown, unknown>;
  readonly handler: JobHandler<unknown, unknown>;
  readonly backoff: BackoffFunction;
  readonly timeoutMs: number | undefined;
}

interface ActiveJob {
  readonly job: Job;
  readonly lease: Lease;
  readonly controller: AbortController;
  /** Set once this worker gives up ownership; the attempt's outcome is then discarded. */
  abandoned: boolean;
  done: Promise<void>;
}

type Outcome =
  { readonly ok: true; readonly value: unknown } | { readonly ok: false; readonly error: unknown };

/**
 * Consumer side of a queue: polls storage, runs handlers with bounded
 * concurrency, renews leases, applies retry policy, and shuts down gracefully.
 */
export class Worker extends TypedEmitter<WorkerEvents> {
  readonly queue: string;
  readonly workerId: string;

  readonly #storage: StorageAdapter;
  readonly #concurrency: number;
  readonly #leaseMs: number;
  readonly #pollIntervalMs: number;
  readonly #timeoutMs: number | undefined;
  readonly #backoff: Backoff | undefined;
  readonly #shutdownTimeoutMs: number | undefined;
  readonly #metrics: MetricsRecorder;
  readonly #handlers = new Map<string, Registration>();
  readonly #active = new Map<string, ActiveJob>();

  #run: Promise<void> | undefined;
  #stop: AbortController | undefined;
  #wakeForSlot: (() => void) | undefined;

  constructor(options: WorkerOptions) {
    super();
    assertNonEmptyString('queue', options.queue);
    this.queue = options.queue;
    this.#storage = options.storage;
    this.#concurrency = options.concurrency ?? 1;
    this.#leaseMs = options.leaseMs ?? 30_000;
    this.#pollIntervalMs = options.pollIntervalMs ?? 1_000;
    this.#timeoutMs = options.timeoutMs;
    this.#backoff = options.backoff;
    this.#shutdownTimeoutMs = options.shutdownTimeoutMs;
    this.workerId = options.workerId ?? `${hostname()}:${process.pid}:${randomUUID().slice(0, 8)}`;

    assertPositiveInteger('concurrency', this.#concurrency);
    assertPositive('leaseMs', this.#leaseMs);
    assertPositive('pollIntervalMs', this.#pollIntervalMs);
    if (this.#timeoutMs !== undefined) assertPositive('timeoutMs', this.#timeoutMs);
    if (this.#shutdownTimeoutMs !== undefined) {
      assertNonNegative('shutdownTimeoutMs', this.#shutdownTimeoutMs);
    }
    assertNonEmptyString('workerId', this.workerId);

    this.#metrics = createMetricsRecorder(options.metrics, (error) => {
      this.emit('error', error);
    });
  }

  /** Whether `run` is in progress (including while draining). */
  get running(): boolean {
    return this.#run !== undefined;
  }

  /** Number of jobs currently being processed. */
  get activeCount(): number {
    return this.#active.size;
  }

  /** Registers the handler for a job type. Must be called before `run`. */
  register<Payload, Result>(
    definition: JobDefinition<Payload, Result>,
    handler: JobHandler<Payload, Result>,
  ): this {
    if (this.running) throw new Error('Cannot register handlers while the worker is running');
    if (this.#handlers.has(definition.name)) {
      throw new Error(`A handler for job "${definition.name}" is already registered`);
    }
    this.#handlers.set(definition.name, {
      definition: definition as JobDefinition<unknown, unknown>,
      handler: handler as JobHandler<unknown, unknown>,
      backoff: resolveBackoff(definition.options.backoff ?? this.#backoff),
      timeoutMs: definition.options.timeoutMs ?? this.#timeoutMs,
    });
    return this;
  }

  /**
   * Processes jobs until `signal` is aborted or `stop()` is called. Resolves
   * once polling has stopped and in-flight jobs have settled (or have been
   * released after `shutdownTimeoutMs`).
   */
  run(options: RunOptions = {}): Promise<void> {
    if (this.#run) throw new Error('Worker is already running');
    if (this.#handlers.size === 0) throw new Error('Register at least one handler before run()');

    const stop = new AbortController();
    this.#stop = stop;
    const external = options.signal;
    const onAbort = (): void => {
      stop.abort();
    };
    if (external?.aborted) stop.abort();
    else external?.addEventListener('abort', onAbort, { once: true });

    this.#run = (async () => {
      try {
        await this.#pollLoop(stop.signal);
        await this.#drain();
      } finally {
        external?.removeEventListener('abort', onAbort);
        this.#stop = undefined;
        this.#run = undefined;
      }
    })();
    return this.#run;
  }

  /** Requests a graceful shutdown and waits for it to complete. */
  async stop(): Promise<void> {
    this.#stop?.abort();
    await this.#run;
  }

  async #pollLoop(signal: AbortSignal): Promise<void> {
    const names = [...this.#handlers.keys()];
    while (!signal.aborted) {
      const capacity = this.#concurrency - this.#active.size;
      if (capacity <= 0) {
        await this.#sleep(signal, undefined);
        continue;
      }

      let claimed: ClaimedJob[];
      try {
        claimed = await this.#claim(names, capacity, signal);
      } catch (error) {
        this.emit('error', error);
        await this.#sleep(signal, this.#pollIntervalMs);
        continue;
      }

      for (const job of claimed) this.#dispatch(job);
      if (claimed.length < capacity) await this.#sleep(signal, this.#pollIntervalMs);
    }
  }

  async #claim(names: string[], limit: number, signal: AbortSignal): Promise<ClaimedJob[]> {
    const claimed = await this.#storage.claim({
      queue: this.queue,
      names,
      limit,
      leaseMs: this.#leaseMs,
      workerId: this.workerId,
    });
    if (!signal.aborted) return claimed;
    // Shutdown began while the claim was in flight: hand the jobs straight back.
    await Promise.all(claimed.map((job) => this.#release(leaseOf(job))));
    return [];
  }

  /**
   * Waits for `ms` (or, when `ms` is undefined, until a slot frees up),
   * returning early if the worker is stopping.
   */
  #sleep(signal: AbortSignal, ms: number | undefined): Promise<void> {
    if (signal.aborted) return Promise.resolve();
    return new Promise((resolve) => {
      const done = (): void => {
        clearTimeout(timer);
        signal.removeEventListener('abort', done);
        this.#wakeForSlot = undefined;
        resolve();
      };
      const timer = ms === undefined ? undefined : setTimeout(done, ms);
      if (ms === undefined) this.#wakeForSlot = done;
      signal.addEventListener('abort', done, { once: true });
    });
  }

  async #drain(): Promise<void> {
    if (this.#active.size === 0) return;
    const settled = Promise.allSettled([...this.#active.values()].map((entry) => entry.done));
    if (this.#shutdownTimeoutMs === undefined) {
      await settled;
      return;
    }

    let timer: NodeJS.Timeout | undefined;
    const deadline = new Promise<'timeout'>((resolve) => {
      timer = setTimeout(resolve, this.#shutdownTimeoutMs, 'timeout');
    });
    const outcome = await Promise.race([settled, deadline]);
    clearTimeout(timer);
    if (outcome !== 'timeout') return;

    await Promise.all(
      [...this.#active.values()].map(async (entry) => {
        this.#abandon(entry, new WorkerShutdownError());
        await this.#release(entry.lease);
      }),
    );
  }

  #dispatch(claimed: ClaimedJob): void {
    const { leaseToken: _leaseToken, ...job } = claimed;
    const entry: ActiveJob = {
      job,
      lease: leaseOf(claimed),
      controller: new AbortController(),
      abandoned: false,
      done: Promise.resolve(),
    };
    this.#active.set(job.id, entry);
    entry.done = this.#process(entry)
      .catch((error: unknown) => {
        this.emit('error', error);
      })
      .finally(() => {
        this.#active.delete(job.id);
        this.#wakeForSlot?.();
      });
  }

  async #process(entry: ActiveJob): Promise<void> {
    const { job } = entry;
    const tags: MetricTags = { queue: job.queue, job: job.name };
    const registration = this.#handlers.get(job.name);

    if (!registration) {
      await this.#recordFailure(
        entry,
        new UnrecoverableError(`No handler for job "${job.name}"`),
        undefined,
      );
      return;
    }
    if (job.attempts > job.maxAttempts) {
      // The previous holder's lease lapsed on the final attempt without a
      // result being recorded: the worker most likely crashed mid-job.
      await this.#recordFailure(entry, new StalledJobError(job.id), registration);
      return;
    }

    this.emit('started', { job });
    this.#metrics.increment('jobs.started', tags);
    this.#metrics.timing('jobs.wait', Math.max(0, Date.now() - job.runAt.getTime()), tags);

    const stopRenewal = this.#startLeaseRenewal(entry);
    const startedAt = performance.now();
    let outcome: Outcome;
    try {
      outcome = { ok: true, value: await this.#invoke(registration, entry) };
    } catch (error) {
      outcome = { ok: false, error };
    } finally {
      stopRenewal();
    }
    if (entry.abandoned) return;

    const durationMs = performance.now() - startedAt;
    this.#metrics.timing('jobs.duration', durationMs, tags);
    if (outcome.ok) await this.#recordSuccess(entry, outcome.value, durationMs);
    else await this.#recordFailure(entry, outcome.error, registration);
  }

  /**
   * Runs the handler, rejecting as soon as the attempt's signal aborts
   * (timeout, lost lease, forced shutdown) even if the handler ignores it.
   */
  #invoke(registration: Registration, entry: ActiveJob): Promise<unknown> {
    const { job, controller } = entry;
    const { signal } = controller;
    const context: JobContext = { job, attempt: job.attempts, signal };

    return new Promise((resolve, reject) => {
      const onAbort = (): void => {
        reject(signal.reason as Error);
      };
      signal.addEventListener('abort', onAbort, { once: true });

      const { timeoutMs } = registration;
      const timer =
        timeoutMs === undefined
          ? undefined
          : setTimeout(() => {
              controller.abort(new JobTimeoutError(timeoutMs));
            }, timeoutMs);

      Promise.resolve()
        .then(() => registration.handler(job.payload, context))
        .then(resolve, reject)
        .finally(() => {
          clearTimeout(timer);
          signal.removeEventListener('abort', onAbort);
        });
    });
  }

  #startLeaseRenewal(entry: ActiveJob): () => void {
    const intervalMs = Math.max(1, Math.floor(this.#leaseMs / 3));
    let stopped = false;
    let timer: NodeJS.Timeout | undefined;

    const renew = async (): Promise<void> => {
      try {
        const held = await this.#storage.renewLease(entry.lease, this.#leaseMs);
        if (stopped) return;
        if (!held) {
          const error = new LeaseLostError(entry.job.id);
          this.#abandon(entry, error);
          this.emit('error', error);
          return;
        }
      } catch (error) {
        if (stopped) return;
        // Transient storage failures are retried on the next tick; if they
        // persist past the lease, the next successful call reports it lost.
        this.emit('error', error);
      }
      schedule();
    };
    const schedule = (): void => {
      timer = setTimeout(() => void renew(), intervalMs);
    };

    schedule();
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }

  #abandon(entry: ActiveJob, reason: Error): void {
    if (entry.abandoned) return;
    entry.abandoned = true;
    entry.controller.abort(reason);
  }

  async #release(lease: Lease): Promise<void> {
    try {
      await this.#storage.release(lease);
    } catch (error) {
      this.emit('error', error);
    }
  }

  async #recordSuccess(entry: ActiveJob, value: unknown, durationMs: number): Promise<void> {
    const { job, lease } = entry;
    try {
      const updated = await this.#storage.complete(lease, value ?? null);
      if (!updated) {
        this.emit('error', new LeaseLostError(job.id));
        return;
      }
      this.#metrics.increment('jobs.completed', { queue: job.queue, job: job.name });
      this.emit('completed', { job: updated, durationMs });
    } catch (error) {
      this.emit('error', error);
    }
  }

  async #recordFailure(
    entry: ActiveJob,
    error: unknown,
    registration: Registration | undefined,
  ): Promise<void> {
    const { job, lease } = entry;
    const tags: MetricTags = { queue: job.queue, job: job.name };
    const retryable =
      registration !== undefined &&
      !(error instanceof UnrecoverableError) &&
      !(error instanceof StalledJobError) &&
      job.attempts < job.maxAttempts;
    const delayMs = retryable ? sanitizeDelay(registration.backoff(job.attempts)) : null;

    this.#metrics.increment('jobs.failed', tags);
    this.emit('failed', { job, error, willRetry: retryable });

    try {
      const updated = await this.#storage.fail(lease, {
        error: formatError(error),
        retryInMs: delayMs,
      });
      if (!updated) {
        this.emit('error', new LeaseLostError(job.id));
        return;
      }
      if (delayMs === null) {
        this.#metrics.increment('jobs.dead', tags);
        this.emit('dead', { job: updated, error });
      } else {
        this.#metrics.increment('jobs.retried', tags);
        this.emit('retried', { job: updated, delayMs });
      }
    } catch (storageError) {
      this.emit('error', storageError);
    }
  }
}

function leaseOf(job: ClaimedJob): Lease {
  return { jobId: job.id, token: job.leaseToken };
}

function sanitizeDelay(delayMs: number): number {
  return Number.isFinite(delayMs) ? Math.max(0, Math.round(delayMs)) : 0;
}
