import { assertNonNegative, assertPositiveInteger } from './internal/validate.js';

export interface ExponentialBackoffOptions {
  /** Delay ceiling for the first retry. Defaults to 1 second. */
  readonly baseMs?: number;
  /** Upper bound for any single delay. Defaults to 5 minutes. */
  readonly maxMs?: number;
}

/** Computes the delay before the next attempt, given the attempt that just failed (1-based). */
export type BackoffFunction = (attempt: number) => number;

export type Backoff = ExponentialBackoffOptions | BackoffFunction;

export const DEFAULT_BACKOFF = { baseMs: 1_000, maxMs: 5 * 60_000 } as const;

/**
 * Exponential backoff with "full jitter": the delay is drawn uniformly from
 * `[0, min(maxMs, baseMs * 2^(attempt - 1)))`.
 *
 * Full jitter spreads retries of jobs that failed together (for example during
 * a downstream outage) instead of having them stampede back in lockstep.
 */
export function exponentialBackoff(
  attempt: number,
  options: ExponentialBackoffOptions = {},
  random: () => number = Math.random,
): number {
  assertPositiveInteger('attempt', attempt);
  const baseMs = options.baseMs ?? DEFAULT_BACKOFF.baseMs;
  const maxMs = options.maxMs ?? DEFAULT_BACKOFF.maxMs;
  assertNonNegative('baseMs', baseMs);
  assertNonNegative('maxMs', maxMs);

  const ceiling = Math.min(maxMs, baseMs * 2 ** (attempt - 1));
  return Math.floor(random() * ceiling);
}

/** Normalises a {@link Backoff} configuration into a function. */
export function resolveBackoff(backoff: Backoff | undefined): BackoffFunction {
  if (typeof backoff === 'function') return backoff;
  const options = backoff ?? {};
  return (attempt) => exponentialBackoff(attempt, options);
}
