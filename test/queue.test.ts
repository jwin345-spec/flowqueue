import { describe, expect, expectTypeOf, it, vi } from 'vitest';
import {
  DEFAULT_MAX_ATTEMPTS,
  DEFAULT_PRUNE_LIMIT,
  MemoryAdapter,
  Queue,
  defineJob,
  type Job,
  type MetricsHook,
  type PayloadOf,
  type ResultOf,
} from '../src/index.js';

interface WelcomeEmail {
  userId: number;
  to: string;
}

const sendWelcome = defineJob<WelcomeEmail, { messageId: string }>('send-welcome');

function setup(options: { metrics?: MetricsHook; defaultMaxAttempts?: number } = {}) {
  const storage = new MemoryAdapter();
  const queue = new Queue({ name: 'emails', storage, ...options });
  return { storage, queue };
}

describe('defineJob', () => {
  it('captures name and options immutably', () => {
    const def = defineJob<{ id: string }>('reindex', { maxAttempts: 2, priority: 3 });
    expect(def).toEqual({ name: 'reindex', options: { maxAttempts: 2, priority: 3 } });
    expect(Object.isFrozen(def)).toBe(true);
    expect(Object.isFrozen(def.options)).toBe(true);
  });

  it('carries payload and result types', () => {
    expectTypeOf<PayloadOf<typeof sendWelcome>>().toEqualTypeOf<WelcomeEmail>();
    expectTypeOf<ResultOf<typeof sendWelcome>>().toEqualTypeOf<{ messageId: string }>();
  });

  it('validates its arguments', () => {
    expect(() => defineJob('')).toThrow(TypeError);
    expect(() => defineJob('x', { maxAttempts: 0 })).toThrow(RangeError);
    expect(() => defineJob('x', { timeoutMs: -5 })).toThrow(RangeError);
  });
});

describe('Queue', () => {
  it('enqueues a typed job with defaults', async () => {
    const { queue } = setup();
    const { job, created } = await queue.enqueue(sendWelcome, { userId: 1, to: 'a@example.com' });

    expect(created).toBe(true);
    expect(job).toMatchObject({
      queue: 'emails',
      name: 'send-welcome',
      payload: { userId: 1, to: 'a@example.com' },
      state: 'pending',
      priority: 0,
      maxAttempts: DEFAULT_MAX_ATTEMPTS,
    });
    expectTypeOf(job).toEqualTypeOf<Job<WelcomeEmail, { messageId: string }>>();
  });

  it('rejects payloads that do not match the definition at compile time', async () => {
    const { queue } = setup();
    // @ts-expect-error -- `to` is missing
    await queue.enqueue(sendWelcome, { userId: 1 });
  });

  it('resolves options as call > definition > queue default', async () => {
    const { queue } = setup({ defaultMaxAttempts: 7 });
    const tuned = defineJob<null>('tuned', { maxAttempts: 2, priority: 4 });

    const fromQueue = await queue.enqueue(sendWelcome, { userId: 1, to: 'x' });
    const fromDefinition = await queue.enqueue(tuned, null);
    const fromCall = await queue.enqueue(tuned, null, { maxAttempts: 9, priority: -1 });

    expect(fromQueue.job).toMatchObject({ maxAttempts: 7, priority: 0 });
    expect(fromDefinition.job).toMatchObject({ maxAttempts: 2, priority: 4 });
    expect(fromCall.job).toMatchObject({ maxAttempts: 9, priority: -1 });
  });

  it('schedules delayed jobs relative to now', async () => {
    vi.useFakeTimers({ now: new Date('2030-01-01T00:00:00Z') });
    try {
      const { queue } = setup();
      const { job } = await queue.enqueue(sendWelcome, { userId: 1, to: 'x' }, { delayMs: 90_000 });
      expect(job.runAt.toISOString()).toBe('2030-01-01T00:01:30.000Z');
    } finally {
      vi.useRealTimers();
    }
  });

  it('deduplicates by idempotency key and emits enqueued once', async () => {
    const increment = vi.fn();
    const { queue } = setup({ metrics: { increment } });
    const enqueued = vi.fn();
    queue.on('enqueued', enqueued);

    const first = await queue.enqueue(
      sendWelcome,
      { userId: 1, to: 'x' },
      { idempotencyKey: 'u1' },
    );
    const second = await queue.enqueue(
      sendWelcome,
      { userId: 1, to: 'x' },
      { idempotencyKey: 'u1' },
    );

    expect(second).toEqual({ job: first.job, created: false });
    expect(enqueued).toHaveBeenCalledTimes(1);
    expect(enqueued).toHaveBeenCalledWith({ job: first.job });
    expect(increment.mock.calls).toEqual([
      ['jobs.enqueued', { queue: 'emails', job: 'send-welcome' }],
      ['jobs.deduplicated', { queue: 'emails', job: 'send-welcome' }],
    ]);
  });

  it.each([
    [{ delayMs: -1 }, RangeError],
    [{ delayMs: Number.NaN }, RangeError],
    [{ priority: 1.5 }, RangeError],
    [{ maxAttempts: 0 }, RangeError],
    [{ idempotencyKey: '' }, TypeError],
  ])('rejects invalid options %o', async (options, errorType) => {
    const { queue } = setup();
    await expect(queue.enqueue(sendWelcome, { userId: 1, to: 'x' }, options)).rejects.toThrow(
      errorType,
    );
  });

  it('only returns jobs that belong to the queue and definition', async () => {
    const storage = new MemoryAdapter();
    const emails = new Queue({ name: 'emails', storage });
    const reports = new Queue({ name: 'reports', storage });
    const other = defineJob<WelcomeEmail>('other');

    const { job } = await emails.enqueue(sendWelcome, { userId: 1, to: 'x' });

    expect(await emails.getJob(sendWelcome, job.id)).toEqual(job);
    expect(await emails.getJob(other, job.id)).toBeNull();
    expect(await reports.getJob(sendWelcome, job.id)).toBeNull();
    expect(await emails.getJob(sendWelcome, 'missing')).toBeNull();
  });

  it('reports counts per state', async () => {
    const { queue } = setup();
    await queue.enqueue(sendWelcome, { userId: 1, to: 'x' });
    expect(await queue.counts()).toEqual({ pending: 1, active: 0, completed: 0, dead: 0 });
  });

  it('prunes only completed jobs from its own queue by default', async () => {
    const { storage, queue } = setup();
    const prune = vi.spyOn(storage, 'prune');

    await queue.prune({ olderThanMs: 60_000 });

    expect(prune).toHaveBeenCalledWith({
      queue: 'emails',
      states: ['completed'],
      olderThanMs: 60_000,
      limit: DEFAULT_PRUNE_LIMIT,
    });
  });

  it.each([
    [{ olderThanMs: -1 }, RangeError],
    [{ olderThanMs: Number.NaN }, RangeError],
    [{ olderThanMs: 0, limit: 0 }, RangeError],
    [{ olderThanMs: 0, states: [] }, TypeError],
    [{ olderThanMs: 0, states: ['pending' as 'dead'] }, TypeError],
  ])('rejects invalid prune options %o without touching storage', async (options, errorType) => {
    const { storage, queue } = setup();
    const prune = vi.spyOn(storage, 'prune');

    await expect(queue.prune(options)).rejects.toThrow(errorType);
    expect(prune).not.toHaveBeenCalled();
  });

  it('isolates failures in listeners and metrics hooks', async () => {
    const { queue } = setup({
      metrics: {
        increment: () => {
          throw new Error('metrics down');
        },
      },
    });
    const errors: unknown[] = [];
    queue.on('error', (error) => errors.push(error));
    queue.on('enqueued', () => {
      throw new Error('listener bug');
    });

    await expect(queue.enqueue(sendWelcome, { userId: 1, to: 'x' })).resolves.toBeDefined();
    expect(errors.map((e) => (e as Error).message)).toEqual(['metrics down', 'listener bug']);
  });
});
