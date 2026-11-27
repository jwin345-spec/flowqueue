import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  JobTimeoutError,
  LeaseLostError,
  MemoryAdapter,
  Queue,
  StalledJobError,
  UnrecoverableError,
  Worker,
  WorkerShutdownError,
  defineJob,
  type WorkerEvents,
  type WorkerOptions,
} from '../src/index.js';
import { advanceUntil } from './helpers/timers.js';

const QUEUE = 'work';
const task = defineJob<{ id: number }, string>('task');

type EventName = Exclude<keyof WorkerEvents, 'error'>;
const EVENT_NAMES: EventName[] = ['started', 'completed', 'failed', 'retried', 'dead'];

const running = new Set<Worker>();

function setup(options: Partial<WorkerOptions> = {}, storage = new MemoryAdapter()) {
  const queue = new Queue({ name: QUEUE, storage });
  const worker = new Worker({
    queue: QUEUE,
    storage,
    pollIntervalMs: 100,
    leaseMs: 1_000,
    workerId: 'worker-under-test',
    ...options,
  });
  const events: { type: EventName; payload: WorkerEvents[EventName] }[] = [];
  for (const type of EVENT_NAMES) {
    worker.on(type, (payload) => events.push({ type, payload }));
  }
  const errors: unknown[] = [];
  worker.on('error', (error) => errors.push(error));

  const start = (signal?: AbortSignal) => {
    running.add(worker);
    const done = worker.run(signal ? { signal } : {});
    const state = { settled: false };
    void done.finally(() => {
      state.settled = true;
      running.delete(worker);
    });
    return { done, state };
  };
  const eventTypes = () => events.map((e) => e.type);
  const count = (type: EventName) => events.filter((e) => e.type === type).length;

  return { storage, queue, worker, events, errors, start, eventTypes, count };
}

function crashClaim(storage: MemoryAdapter, leaseMs = 1_000) {
  return storage.claim({
    queue: QUEUE,
    names: [task.name],
    limit: 1,
    leaseMs,
    workerId: 'crashed',
  });
}

beforeEach(() => {
  vi.useFakeTimers();
});

afterEach(async () => {
  for (const worker of running) {
    const stopped = worker.stop();
    let done = false;
    void stopped.finally(() => (done = true));
    await advanceUntil(() => done);
  }
  vi.useRealTimers();
});

describe('Worker', () => {
  describe('processing', () => {
    it('runs a job and records its result', async () => {
      const t = setup();
      const handler = vi.fn((payload: { id: number }) => `done-${payload.id}`);
      t.worker.register(task, handler);
      const { job } = await t.queue.enqueue(task, { id: 7 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1);

      expect(handler).toHaveBeenCalledWith(
        { id: 7 },
        expect.objectContaining({ attempt: 1, signal: expect.any(AbortSignal) as unknown }),
      );
      expect(t.eventTypes()).toEqual(['started', 'completed']);
      expect(await t.queue.getJob(task, job.id)).toMatchObject({
        state: 'completed',
        result: 'done-7',
        attempts: 1,
      });
    });

    it('never exceeds the concurrency limit', async () => {
      const t = setup({ concurrency: 3 });
      let active = 0;
      let peak = 0;
      t.worker.register(task, async () => {
        active++;
        peak = Math.max(peak, active);
        await new Promise((resolve) => setTimeout(resolve, 500));
        active--;
        return 'ok';
      });
      for (let id = 0; id < 10; id++) await t.queue.enqueue(task, { id });

      t.start();
      await advanceUntil(() => t.count('completed') === 10);

      expect(peak).toBe(3);
    });

    it('only claims jobs it has handlers for', async () => {
      const t = setup();
      const unknown = defineJob<null>('unknown');
      t.worker.register(task, () => 'ok');
      const { job: foreign } = await t.queue.enqueue(unknown, null);
      await t.queue.enqueue(task, { id: 1 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1);
      await vi.advanceTimersByTimeAsync(1_000);

      expect((await t.storage.getJob(foreign.id))?.state).toBe('pending');
    });

    it('waits for delayed jobs to become due', async () => {
      const t = setup();
      t.worker.register(task, () => 'ok');
      await t.queue.enqueue(task, { id: 1 }, { delayMs: 5_000 });

      t.start();
      await vi.advanceTimersByTimeAsync(4_800);
      expect(t.count('started')).toBe(0);
      await advanceUntil(() => t.count('completed') === 1);
    });
  });

  describe('retries', () => {
    it('retries failed attempts using the backoff policy', async () => {
      const t = setup({ backoff: (attempt) => attempt * 1_000 });
      const startedAt: number[] = [];
      t.worker.register(task, (_payload, { attempt }) => {
        startedAt.push(Date.now());
        if (attempt < 3) throw new Error(`flaky ${attempt}`);
        return 'finally';
      });
      const { job } = await t.queue.enqueue(task, { id: 1 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1);

      expect(t.eventTypes()).toEqual([
        'started',
        'failed',
        'retried',
        'started',
        'failed',
        'retried',
        'started',
        'completed',
      ]);
      const delays = t.events
        .filter((e) => e.type === 'retried')
        .map((e) => (e.payload as WorkerEvents['retried']).delayMs);
      expect(delays).toEqual([1_000, 2_000]);
      expect(startedAt[1]! - startedAt[0]!).toBeGreaterThanOrEqual(1_000);
      expect(startedAt[2]! - startedAt[1]!).toBeGreaterThanOrEqual(2_000);
      expect(await t.queue.getJob(task, job.id)).toMatchObject({ attempts: 3, result: 'finally' });
    });

    it('dead-letters a job once attempts are exhausted', async () => {
      const t = setup({ backoff: () => 100 });
      t.worker.register(task, () => {
        throw new Error('always broken');
      });
      const { job } = await t.queue.enqueue(task, { id: 1 }, { maxAttempts: 2 });

      t.start();
      await advanceUntil(() => t.count('dead') === 1);

      const failures = t.events
        .filter((e) => e.type === 'failed')
        .map((e) => (e.payload as WorkerEvents['failed']).willRetry);
      expect(failures).toEqual([true, false]);
      const stored = await t.queue.getJob(task, job.id);
      expect(stored).toMatchObject({ state: 'dead', attempts: 2 });
      expect(stored?.lastError).toContain('always broken');
    });

    it('skips remaining attempts for UnrecoverableError', async () => {
      const t = setup();
      t.worker.register(task, () => {
        throw new UnrecoverableError('invalid address');
      });
      const { job } = await t.queue.enqueue(task, { id: 1 }, { maxAttempts: 5 });

      t.start();
      await advanceUntil(() => t.count('dead') === 1);

      expect(t.eventTypes()).toEqual(['started', 'failed', 'dead']);
      expect((await t.storage.getJob(job.id))?.attempts).toBe(1);
    });

    it('prefers the job definition backoff over the worker default', async () => {
      const t = setup({ backoff: () => 60_000 });
      const quick = defineJob<{ id: number }, string>('task', { backoff: () => 10 });
      t.worker.register(quick, (_payload, { attempt }) => {
        if (attempt === 1) throw new Error('once');
        return 'ok';
      });
      await t.queue.enqueue(quick, { id: 1 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1, { maxMs: 1_000 });
    });
  });

  describe('timeouts', () => {
    it('aborts an attempt that exceeds its timeout and retries it', async () => {
      const t = setup({ timeoutMs: 60_000, backoff: () => 0 });
      const slow = defineJob<{ id: number }, string>('task', { timeoutMs: 500 });
      const reasons: unknown[] = [];
      t.worker.register(slow, (_payload, { signal, attempt }) => {
        if (attempt > 1) return 'fast enough';
        return new Promise<string>((_resolve, reject) => {
          signal.addEventListener('abort', () => {
            reasons.push(signal.reason);
            reject(new Error('cancelled'));
          });
        });
      });
      await t.queue.enqueue(slow, { id: 1 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1);

      expect(reasons).toEqual([expect.any(JobTimeoutError)]);
      const failed = t.events.find((e) => e.type === 'failed')?.payload as WorkerEvents['failed'];
      expect(failed.error).toBeInstanceOf(JobTimeoutError);
    });

    it('frees the slot even if the handler ignores the abort signal', async () => {
      const t = setup({ timeoutMs: 200 });
      t.worker.register(task, () => new Promise<string>(() => undefined));
      await t.queue.enqueue(task, { id: 1 }, { maxAttempts: 1 });

      t.start();
      await advanceUntil(() => t.count('dead') === 1, { maxMs: 1_000 });
      expect(t.worker.activeCount).toBe(0);
    });
  });

  describe('leases', () => {
    it('renews the lease while a long job runs', async () => {
      const t = setup({ leaseMs: 1_000 });
      t.worker.register(task, async () => {
        await new Promise((resolve) => setTimeout(resolve, 5_000));
        return 'long';
      });
      const { job } = await t.queue.enqueue(task, { id: 1 });

      t.start();
      await vi.advanceTimersByTimeAsync(3_000);
      expect(await crashClaim(t.storage)).toEqual([]);
      expect((await t.storage.getJob(job.id))?.leaseExpiresAt?.getTime()).toBeGreaterThan(
        Date.now(),
      );

      await advanceUntil(() => t.count('completed') === 1);
      expect((await t.storage.getJob(job.id))?.attempts).toBe(1);
    });

    it('reclaims a job abandoned by a crashed worker after its lease expires', async () => {
      const t = setup();
      const startedAt: number[] = [];
      t.worker.register(task, () => {
        startedAt.push(Date.now());
        return 'recovered';
      });
      const { job } = await t.queue.enqueue(task, { id: 1 });
      const leasedAt = Date.now();
      await crashClaim(t.storage, 2_000);

      t.start();
      await advanceUntil(() => t.count('completed') === 1);

      expect(startedAt[0]! - leasedAt).toBeGreaterThanOrEqual(2_000);
      expect(await t.storage.getJob(job.id)).toMatchObject({ state: 'completed', attempts: 2 });
    });

    it('dead-letters a job whose final attempt stalled', async () => {
      const t = setup();
      const handler = vi.fn(() => 'unreachable');
      t.worker.register(task, handler);
      const { job } = await t.queue.enqueue(task, { id: 1 }, { maxAttempts: 1 });
      await crashClaim(t.storage);

      t.start();
      await advanceUntil(() => t.count('dead') === 1);

      expect(handler).not.toHaveBeenCalled();
      const dead = t.events.find((e) => e.type === 'dead')?.payload as WorkerEvents['dead'];
      expect(dead.error).toBeInstanceOf(StalledJobError);
      expect((await t.storage.getJob(job.id))?.lastError).toContain('stalled');
    });

    it('aborts the handler and discards the outcome when the lease is lost', async () => {
      class LosingAdapter extends MemoryAdapter {
        override renewLease(): Promise<boolean> {
          return Promise.resolve(false);
        }
      }
      const t = setup({}, new LosingAdapter());
      let reason: unknown;
      t.worker.register(task, (_payload, { signal }) => {
        signal.addEventListener('abort', () => {
          reason = signal.reason as unknown;
        });
        return new Promise<string>(() => undefined);
      });
      const { job } = await t.queue.enqueue(task, { id: 1 });

      t.start();
      await advanceUntil(() => t.errors.length > 0, { stepMs: 1 });
      await vi.advanceTimersByTimeAsync(0);

      expect(t.errors[0]).toBeInstanceOf(LeaseLostError);
      expect(reason).toBeInstanceOf(LeaseLostError);
      expect(t.worker.activeCount).toBe(0);
      expect(t.eventTypes()).toEqual(['started']);
      // Nothing was written: the job stays leased until its lease lapses and
      // any worker (including this one) may reclaim it.
      expect((await t.storage.getJob(job.id))?.state).toBe('active');
    });
  });

  describe('shutdown', () => {
    it('stops claiming and waits for in-flight jobs when the signal aborts', async () => {
      const t = setup({ concurrency: 1 });
      t.worker.register(task, async () => {
        await new Promise((resolve) => setTimeout(resolve, 2_000));
        return 'finished';
      });
      const { job: first } = await t.queue.enqueue(task, { id: 1 });
      const { job: second } = await t.queue.enqueue(task, { id: 2 });
      const controller = new AbortController();

      const { state } = t.start(controller.signal);
      await advanceUntil(() => t.count('started') === 1);
      controller.abort();

      await vi.advanceTimersByTimeAsync(1_000);
      expect(state.settled).toBe(false);
      await advanceUntil(() => state.settled);

      expect(t.worker.running).toBe(false);
      expect((await t.storage.getJob(first.id))?.state).toBe('completed');
      expect(await t.storage.getJob(second.id)).toMatchObject({ state: 'pending', attempts: 0 });
    });

    it('releases jobs that outlive shutdownTimeoutMs', async () => {
      const t = setup({ shutdownTimeoutMs: 500 });
      let reason: unknown;
      t.worker.register(task, (_payload, { signal }) => {
        signal.addEventListener('abort', () => {
          reason = signal.reason as unknown;
        });
        return new Promise<string>(() => undefined);
      });
      const { job } = await t.queue.enqueue(task, { id: 1 });

      const { state } = t.start();
      await advanceUntil(() => t.count('started') === 1);
      const stopped = t.worker.stop();
      await vi.advanceTimersByTimeAsync(400);
      expect(state.settled).toBe(false);
      await advanceUntil(() => state.settled);
      await stopped;

      expect(reason).toBeInstanceOf(WorkerShutdownError);
      expect(await t.storage.getJob(job.id)).toMatchObject({ state: 'pending', attempts: 0 });
      expect(t.eventTypes()).toEqual(['started']);
    });

    it('returns immediately when started with an aborted signal', async () => {
      const t = setup();
      const handler = vi.fn(() => 'never');
      t.worker.register(task, handler);
      await t.queue.enqueue(task, { id: 1 });

      await t.worker.run({ signal: AbortSignal.abort() });
      expect(handler).not.toHaveBeenCalled();
    });

    it('can run again after stopping', async () => {
      const t = setup();
      t.worker.register(task, () => 'ok');
      t.start();
      await vi.advanceTimersByTimeAsync(100);
      const stopped = t.worker.stop();
      await vi.advanceTimersByTimeAsync(0);
      await stopped;

      await t.queue.enqueue(task, { id: 1 });
      t.start();
      await advanceUntil(() => t.count('completed') === 1);
    });
  });

  describe('observability', () => {
    it('reports counters and timings to the metrics hook', async () => {
      const increment = vi.fn();
      const timing = vi.fn();
      const t = setup({ metrics: { increment, timing } });
      t.worker.register(task, async () => {
        await new Promise((resolve) => setTimeout(resolve, 250));
        return 'ok';
      });
      await t.queue.enqueue(task, { id: 1 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1);

      const tags = { queue: QUEUE, job: 'task' };
      expect(increment.mock.calls).toEqual([
        ['jobs.started', tags],
        ['jobs.completed', tags],
      ]);
      expect(timing).toHaveBeenCalledWith('jobs.wait', expect.any(Number), tags);
      expect(timing).toHaveBeenCalledWith('jobs.duration', expect.any(Number), tags);
    });

    it('keeps processing when listeners or metrics throw', async () => {
      const t = setup({
        metrics: {
          increment: () => {
            throw new Error('metrics bug');
          },
        },
      });
      t.worker.on('started', () => {
        throw new Error('listener bug');
      });
      t.worker.register(task, () => 'ok');
      await t.queue.enqueue(task, { id: 1 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1);
      expect(t.errors.map((e) => (e as Error).message)).toContain('listener bug');
      expect(t.errors.map((e) => (e as Error).message)).toContain('metrics bug');
    });

    it('surfaces storage errors and keeps polling', async () => {
      class FlakyAdapter extends MemoryAdapter {
        failures = 2;
        override claim(...args: Parameters<MemoryAdapter['claim']>) {
          if (this.failures-- > 0) return Promise.reject(new Error('connection reset'));
          return super.claim(...args);
        }
      }
      const t = setup({}, new FlakyAdapter());
      t.worker.register(task, () => 'ok');
      await t.queue.enqueue(task, { id: 1 });

      t.start();
      await advanceUntil(() => t.count('completed') === 1);
      expect(t.errors).toHaveLength(2);
    });
  });

  describe('configuration', () => {
    it('validates options', () => {
      const storage = new MemoryAdapter();
      expect(() => new Worker({ queue: '', storage })).toThrow(TypeError);
      expect(() => new Worker({ queue: QUEUE, storage, concurrency: 0 })).toThrow(RangeError);
      expect(() => new Worker({ queue: QUEUE, storage, leaseMs: 0 })).toThrow(RangeError);
      expect(() => new Worker({ queue: QUEUE, storage, timeoutMs: -1 })).toThrow(RangeError);
    });

    it('guards against misuse of the lifecycle', async () => {
      const t = setup();
      expect(() => t.worker.run()).toThrow(/at least one handler/);

      t.worker.register(task, () => 'ok');
      expect(() => t.worker.register(task, () => 'again')).toThrow(/already registered/);

      t.start();
      expect(() => t.worker.run()).toThrow(/already running/);
      expect(() => t.worker.register(defineJob('late'), () => undefined)).toThrow(/running/);
      await vi.advanceTimersByTimeAsync(0);
    });
  });
});
