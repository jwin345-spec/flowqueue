import type { Job } from './types.js';

type Listener<T> = (payload: T) => void;

/**
 * Minimal typed event emitter.
 *
 * Unlike `node:events`, a throwing listener never propagates into the code
 * that emitted the event: queue and worker internals must not be derailed by a
 * faulty logging or metrics callback. Listener errors are re-emitted as
 * `error`; errors with no `error` listener become process warnings so they are
 * never silently lost.
 */
export class TypedEmitter<Events extends { error: unknown }> {
  readonly #listeners = new Map<keyof Events, Set<Listener<never>>>();

  /** Subscribes to an event and returns a function that unsubscribes. */
  on<K extends keyof Events>(event: K, listener: Listener<Events[K]>): () => void {
    let set = this.#listeners.get(event);
    if (!set) {
      set = new Set();
      this.#listeners.set(event, set);
    }
    set.add(listener);
    return () => {
      this.off(event, listener);
    };
  }

  off<K extends keyof Events>(event: K, listener: Listener<Events[K]>): void {
    this.#listeners.get(event)?.delete(listener);
  }

  listenerCount(event: keyof Events): number {
    return this.#listeners.get(event)?.size ?? 0;
  }

  protected emit<K extends keyof Events>(event: K, payload: Events[K]): void {
    const listeners = this.#listeners.get(event);
    if (!listeners || listeners.size === 0) {
      if (event === 'error') warn(payload);
      return;
    }
    for (const listener of [...listeners]) {
      try {
        (listener as Listener<Events[K]>)(payload);
      } catch (error) {
        if (event === 'error') warn(error);
        else this.emit('error', error);
      }
    }
  }
}

function warn(error: unknown): void {
  process.emitWarning(error instanceof Error ? error : new Error(String(error)), {
    code: 'FLOWQUEUE_UNHANDLED_ERROR',
  });
}

export interface QueueEvents {
  /** A new job was persisted. Not emitted for idempotent duplicates. */
  enqueued: { readonly job: Job };
  error: unknown;
}

export interface WorkerEvents {
  /** A handler is about to run. */
  started: { readonly job: Job };
  completed: { readonly job: Job; readonly durationMs: number };
  /** An attempt failed. Always followed by `retried` or `dead` once the outcome is stored. */
  failed: { readonly job: Job; readonly error: unknown; readonly willRetry: boolean };
  retried: { readonly job: Job; readonly delayMs: number };
  dead: { readonly job: Job; readonly error: unknown };
  /** Infrastructure errors: storage failures, lost leases, throwing listeners. */
  error: unknown;
}
