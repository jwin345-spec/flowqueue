import { stringifyJson } from './internal/json.js';

/** Base class for errors raised by flowqueue itself. */
export class FlowQueueError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

/**
 * Throw from a handler to fail the job permanently. The job moves straight to
 * the `dead` state regardless of remaining attempts.
 */
export class UnrecoverableError extends FlowQueueError {}

/** Abort reason used when a handler exceeds its timeout. */
export class JobTimeoutError extends FlowQueueError {
  constructor(readonly timeoutMs: number) {
    super(`Job exceeded its timeout of ${timeoutMs}ms`);
  }
}

/**
 * The worker no longer holds the job's lease, typically because renewal failed
 * long enough for the lease to expire and another worker reclaimed the job.
 * The result of the current attempt is discarded.
 */
export class LeaseLostError extends FlowQueueError {
  constructor(readonly jobId: string) {
    super(`Lease lost for job ${jobId}`);
  }
}

/**
 * Recorded on a job whose final attempt never reported back, e.g. because the
 * worker process crashed while holding the lease.
 */
export class StalledJobError extends FlowQueueError {
  constructor(readonly jobId: string) {
    super(`Job ${jobId} stalled: its lease expired during the final attempt`);
  }
}

/** Abort reason passed to handlers still running when a forced shutdown begins. */
export class WorkerShutdownError extends FlowQueueError {
  constructor() {
    super('Worker shut down before the job finished');
  }
}

const MAX_ERROR_LENGTH = 8_000;

/** Serialises an arbitrary thrown value for storage in `Job.lastError`. */
export function formatError(error: unknown): string {
  let text: string;
  if (error instanceof Error) {
    text = error.stack ?? `${error.name}: ${error.message}`;
  } else if (typeof error === 'string') {
    text = error;
  } else {
    try {
      text = stringifyJson(error) ?? String(error);
    } catch {
      text = String(error);
    }
  }
  return text.length > MAX_ERROR_LENGTH ? `${text.slice(0, MAX_ERROR_LENGTH)}…` : text;
}
