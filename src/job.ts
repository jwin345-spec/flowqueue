import type { Backoff } from './backoff.js';
import {
  assertNonEmptyString,
  assertPositive,
  assertPositiveInteger,
} from './internal/validate.js';
import type { Job } from './types.js';

export interface JobOptions {
  /** Total attempts including the first one. Overrides the queue default. */
  readonly maxAttempts?: number;
  /** Default priority for enqueued jobs. Higher runs first. */
  readonly priority?: number;
  /** Per-attempt timeout. Overrides the worker default. */
  readonly timeoutMs?: number;
  /** Retry delay policy. Overrides the worker default. */
  readonly backoff?: Backoff;
}

declare const jobTypes: unique symbol;

/**
 * A named, typed job. The definition carries no behaviour; it ties together
 * the producer (`Queue.enqueue`) and consumer (`Worker.register`) so both
 * sides agree on payload and result types at compile time.
 */
export interface JobDefinition<Payload, Result = void> {
  readonly name: string;
  readonly options: Readonly<JobOptions>;
  /** Phantom marker; never present at runtime. */
  readonly [jobTypes]?: (payload: Payload) => Result;
}

export type PayloadOf<D> = D extends JobDefinition<infer P, unknown> ? P : never;
export type ResultOf<D> = D extends JobDefinition<never, infer R> ? R : never;

export interface JobContext<Payload = unknown, Result = unknown> {
  readonly job: Job<Payload, Result>;
  /** 1-based attempt number. */
  readonly attempt: number;
  /**
   * Aborted when the attempt times out, the lease is lost, or the worker is
   * forced to shut down. Long-running handlers should forward it to any I/O
   * they perform.
   */
  readonly signal: AbortSignal;
}

export type JobHandler<Payload, Result> = (
  payload: Payload,
  context: JobContext<Payload, Result>,
) => Result | Promise<Result>;

/**
 * Declares a job type.
 *
 * ```ts
 * const sendEmail = defineJob<{ to: string }, { messageId: string }>('send-email', {
 *   maxAttempts: 5,
 *   timeoutMs: 10_000,
 * });
 * ```
 */
export function defineJob<Payload, Result = void>(
  name: string,
  options: JobOptions = {},
): JobDefinition<Payload, Result> {
  assertNonEmptyString('name', name);
  if (options.maxAttempts !== undefined) assertPositiveInteger('maxAttempts', options.maxAttempts);
  if (options.timeoutMs !== undefined) assertPositive('timeoutMs', options.timeoutMs);
  return Object.freeze({ name, options: Object.freeze({ ...options }) });
}
