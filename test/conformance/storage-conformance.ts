import { randomUUID } from 'node:crypto';
import { beforeEach, describe, expect, it } from 'vitest';
import type {
  ClaimRequest,
  ClaimedJob,
  Lease,
  NewJob,
  PruneRequest,
  StorageAdapter,
} from '../../src/index.js';
import { sleep } from '../helpers/timers.js';

/**
 * Behavioural contract every StorageAdapter must satisfy. Runs in real time
 * because durable adapters use the database clock, not the process clock.
 */
export function describeStorageConformance(
  label: string,
  createAdapter: () => Promise<StorageAdapter>,
): void {
  describe(`${label} conformance`, () => {
    let storage: StorageAdapter;

    beforeEach(async () => {
      storage = await createAdapter();
    });

    const job = (overrides: Partial<NewJob> = {}): NewJob => ({
      queue: 'default',
      name: 'task',
      payload: { n: 1 },
      priority: 0,
      maxAttempts: 3,
      delayMs: 0,
      idempotencyKey: null,
      ...overrides,
    });

    const claimRequest = (overrides: Partial<ClaimRequest> = {}): ClaimRequest => ({
      queue: 'default',
      names: ['task'],
      limit: 10,
      leaseMs: 30_000,
      workerId: 'worker-a',
      ...overrides,
    });

    const leaseOf = (claimed: ClaimedJob): Lease => ({
      jobId: claimed.id,
      token: claimed.leaseToken,
    });

    async function claimOne(overrides: Partial<ClaimRequest> = {}): Promise<ClaimedJob> {
      const [claimed] = await storage.claim(claimRequest({ limit: 1, ...overrides }));
      if (!claimed) throw new Error('expected a job to be claimed');
      return claimed;
    }

    describe('enqueue', () => {
      it('persists a pending job with the given attributes', async () => {
        const { job: created, created: isNew } = await storage.enqueue(
          job({ payload: { to: 'a@example.com' }, priority: 5, maxAttempts: 4 }),
        );

        expect(isNew).toBe(true);
        expect(created).toMatchObject({
          queue: 'default',
          name: 'task',
          payload: { to: 'a@example.com' },
          state: 'pending',
          priority: 5,
          attempts: 0,
          maxAttempts: 4,
          idempotencyKey: null,
          leaseExpiresAt: null,
          lockedBy: null,
          result: null,
          lastError: null,
          finishedAt: null,
        });
        expect(created.id).toEqual(expect.any(String));
        expect(created.runAt).toBeInstanceOf(Date);
        expect(await storage.getJob(created.id)).toEqual(created);
      });

      it('stores payloads with JSON semantics', async () => {
        const date = new Date('2024-01-02T03:04:05.000Z');
        const { job: withDate } = await storage.enqueue(
          job({ payload: { at: date, skip: undefined } }),
        );
        const { job: withUndefined } = await storage.enqueue(job({ payload: undefined }));

        expect(withDate.payload).toEqual({ at: '2024-01-02T03:04:05.000Z' });
        expect(withUndefined.payload).toBeNull();
      });

      it('returns the existing job for a duplicate idempotency key', async () => {
        const first = await storage.enqueue(job({ idempotencyKey: 'welcome:42', payload: 1 }));
        const second = await storage.enqueue(job({ idempotencyKey: 'welcome:42', payload: 2 }));

        expect(second.created).toBe(false);
        expect(second.job.id).toBe(first.job.id);
        expect(second.job.payload).toBe(1);
      });

      it('scopes idempotency keys to the queue', async () => {
        const a = await storage.enqueue(job({ queue: 'a', idempotencyKey: 'k' }));
        const b = await storage.enqueue(job({ queue: 'b', idempotencyKey: 'k' }));

        expect(b.created).toBe(true);
        expect(b.job.id).not.toBe(a.job.id);
      });

      it('never deduplicates jobs without a key', async () => {
        const a = await storage.enqueue(job());
        const b = await storage.enqueue(job());
        expect(b.created).toBe(true);
        expect(b.job.id).not.toBe(a.job.id);
      });
    });

    describe('claim', () => {
      it('leases a job: active, attempt counted, owner and expiry recorded', async () => {
        const { job: created } = await storage.enqueue(job());
        const claimed = await claimOne({ workerId: 'worker-z' });

        expect(claimed.id).toBe(created.id);
        expect(claimed).toMatchObject({ state: 'active', attempts: 1, lockedBy: 'worker-z' });
        expect(claimed.leaseToken).toEqual(expect.any(String));
        expect(claimed.leaseExpiresAt!.getTime()).toBeGreaterThan(Date.now() + 20_000);
      });

      it('orders by priority, then run time, then insertion order', async () => {
        const low = await storage.enqueue(job({ payload: 'low', priority: -1 }));
        const first = await storage.enqueue(job({ payload: 'first' }));
        const second = await storage.enqueue(job({ payload: 'second' }));
        const urgent = await storage.enqueue(job({ payload: 'urgent', priority: 10 }));

        const claimed = await storage.claim(claimRequest());
        expect(claimed.map((c) => c.id)).toEqual([
          urgent.job.id,
          first.job.id,
          second.job.id,
          low.job.id,
        ]);
      });

      it('respects the limit', async () => {
        for (let i = 0; i < 5; i++) await storage.enqueue(job());
        expect(await storage.claim(claimRequest({ limit: 2 }))).toHaveLength(2);
        expect(await storage.claim(claimRequest({ limit: 10 }))).toHaveLength(3);
      });

      it('only claims from the requested queue and job names', async () => {
        await storage.enqueue(job({ queue: 'other' }));
        await storage.enqueue(job({ name: 'unhandled' }));
        const { job: wanted } = await storage.enqueue(job({ name: 'wanted' }));

        const claimed = await storage.claim(claimRequest({ names: ['task', 'wanted'] }));
        expect(claimed.map((c) => c.id)).toEqual([wanted.id]);
      });

      it('gives concurrent claimers disjoint sets of jobs', async () => {
        for (let i = 0; i < 20; i++) await storage.enqueue(job());
        const batches = await Promise.all(
          ['w1', 'w2', 'w3', 'w4'].map((workerId) =>
            storage.claim(claimRequest({ workerId, limit: 6 })),
          ),
        );
        const ids = batches.flat().map((c) => c.id);
        expect(ids).toHaveLength(20);
        expect(new Set(ids).size).toBe(20);
      });

      it('never hands out a job whose lease is still valid', async () => {
        await storage.enqueue(job());
        await claimOne();
        expect(await storage.claim(claimRequest({ workerId: 'worker-b' }))).toEqual([]);
      });

      it('does not claim delayed jobs before they are due', async () => {
        await storage.enqueue(job({ delayMs: 60_000 }));
        const { job: soon } = await storage.enqueue(job({ delayMs: 40 }));

        expect(await storage.claim(claimRequest())).toEqual([]);
        await sleep(80);
        expect((await storage.claim(claimRequest())).map((c) => c.id)).toEqual([soon.id]);
      });

      it('reclaims a job whose lease expired and fences the previous holder', async () => {
        await storage.enqueue(job());
        const first = await claimOne({ leaseMs: 20 });
        await sleep(60);

        const second = await claimOne({ workerId: 'worker-b' });
        expect(second.id).toBe(first.id);
        expect(second.attempts).toBe(2);
        expect(second.lockedBy).toBe('worker-b');
        expect(second.leaseToken).not.toBe(first.leaseToken);

        expect(await storage.complete(leaseOf(first), 'stale')).toBeNull();
        expect(await storage.renewLease(leaseOf(first), 1_000)).toBe(false);
        expect(await storage.complete(leaseOf(second), 'fresh')).toMatchObject({
          state: 'completed',
          result: 'fresh',
        });
      });
    });

    describe('renewLease', () => {
      it('extends the lease for the current holder only', async () => {
        await storage.enqueue(job());
        const claimed = await claimOne({ leaseMs: 50 });

        expect(await storage.renewLease({ jobId: claimed.id, token: randomUUID() }, 60_000)).toBe(
          false,
        );
        expect(await storage.renewLease(leaseOf(claimed), 60_000)).toBe(true);
        await sleep(80);
        expect(await storage.claim(claimRequest({ workerId: 'worker-b' }))).toEqual([]);

        const renewed = await storage.getJob(claimed.id);
        expect(renewed!.leaseExpiresAt!.getTime()).toBeGreaterThan(Date.now() + 30_000);
      });

      it('returns false for unknown jobs', async () => {
        expect(await storage.renewLease({ jobId: '987654', token: randomUUID() }, 1_000)).toBe(
          false,
        );
      });
    });

    describe('complete', () => {
      it('stores the result and clears the lease', async () => {
        await storage.enqueue(job());
        const claimed = await claimOne();

        const completed = await storage.complete(leaseOf(claimed), { messageId: 'm-1' });
        expect(completed).toMatchObject({
          state: 'completed',
          result: { messageId: 'm-1' },
          leaseExpiresAt: null,
          lockedBy: null,
        });
        expect(completed!.finishedAt).toBeInstanceOf(Date);
        expect(await storage.getJob(claimed.id)).toEqual(completed);
      });

      it('is rejected once the job has settled', async () => {
        await storage.enqueue(job());
        const claimed = await claimOne();
        await storage.complete(leaseOf(claimed), null);

        expect(await storage.complete(leaseOf(claimed), null)).toBeNull();
        expect(await storage.fail(leaseOf(claimed), { error: 'x', retryInMs: 0 })).toBeNull();
        expect(await storage.release(leaseOf(claimed))).toBeNull();
      });
    });

    describe('fail', () => {
      it('reschedules the job when a retry delay is given', async () => {
        await storage.enqueue(job());
        const claimed = await claimOne();

        const failed = await storage.fail(leaseOf(claimed), { error: 'boom', retryInMs: 60_000 });
        expect(failed).toMatchObject({
          state: 'pending',
          attempts: 1,
          lastError: 'boom',
          lockedBy: null,
          leaseExpiresAt: null,
          finishedAt: null,
        });
        expect(failed!.runAt.getTime()).toBeGreaterThan(Date.now() + 50_000);
        expect(await storage.claim(claimRequest())).toEqual([]);
      });

      it('makes a job with zero retry delay claimable immediately', async () => {
        await storage.enqueue(job());
        const claimed = await claimOne();
        await storage.fail(leaseOf(claimed), { error: 'boom', retryInMs: 0 });

        const again = await claimOne();
        expect(again).toMatchObject({ id: claimed.id, attempts: 2 });
      });

      it('dead-letters the job when no retry delay is given', async () => {
        await storage.enqueue(job());
        const claimed = await claimOne();

        const dead = await storage.fail(leaseOf(claimed), { error: 'fatal', retryInMs: null });
        expect(dead).toMatchObject({ state: 'dead', lastError: 'fatal', lockedBy: null });
        expect(dead!.finishedAt).toBeInstanceOf(Date);
        expect(await storage.claim(claimRequest())).toEqual([]);
      });
    });

    describe('release', () => {
      it('returns the job to pending without consuming an attempt', async () => {
        await storage.enqueue(job());
        const claimed = await claimOne();

        expect(await storage.release(leaseOf(claimed))).toMatchObject({
          state: 'pending',
          attempts: 0,
          lockedBy: null,
        });
        expect(await claimOne()).toMatchObject({ id: claimed.id, attempts: 1 });
      });
    });

    describe('prune', () => {
      const pruneRequest = (overrides: Partial<PruneRequest> = {}): PruneRequest => ({
        queue: 'default',
        states: ['completed', 'dead'],
        olderThanMs: 0,
        limit: 100,
        ...overrides,
      });

      async function finishOne(
        state: 'completed' | 'dead',
        overrides: Partial<NewJob> = {},
      ): Promise<string> {
        const { job: created } = await storage.enqueue(job(overrides));
        const claimed = await claimOne({ queue: created.queue });
        if (state === 'completed') await storage.complete(leaseOf(claimed), null);
        else await storage.fail(leaseOf(claimed), { error: 'x', retryInMs: null });
        return claimed.id;
      }

      const exists = async (id: string) => (await storage.getJob(id)) !== null;

      it('deletes only the requested states', async () => {
        const completed = await finishOne('completed');
        const dead = await finishOne('dead');

        expect(await storage.prune(pruneRequest({ states: ['completed'] }))).toBe(1);
        expect(await exists(completed)).toBe(false);
        expect(await exists(dead)).toBe(true);

        expect(await storage.prune(pruneRequest({ states: ['dead'] }))).toBe(1);
        expect(await exists(dead)).toBe(false);
      });

      it('never deletes pending or active jobs', async () => {
        await storage.enqueue(job());
        const active = await claimOne();
        const { job: pending } = await storage.enqueue(job({ delayMs: 60_000 }));

        expect(await storage.prune(pruneRequest())).toBe(0);
        expect(await exists(active.id)).toBe(true);
        expect(await exists(pending.id)).toBe(true);
      });

      it('keeps jobs that finished more recently than the cutoff', async () => {
        const old = await finishOne('completed');
        await sleep(120);
        const recent = await finishOne('completed');

        expect(await storage.prune(pruneRequest({ olderThanMs: 60_000 }))).toBe(0);
        expect(await storage.prune(pruneRequest({ olderThanMs: 100 }))).toBe(1);
        expect(await exists(old)).toBe(false);
        expect(await exists(recent)).toBe(true);
      });

      it('deletes the oldest jobs first, up to the limit', async () => {
        const ids: string[] = [];
        for (let i = 0; i < 3; i++) {
          ids.push(await finishOne('completed'));
          await sleep(5);
        }

        expect(await storage.prune(pruneRequest({ limit: 2 }))).toBe(2);
        expect(await Promise.all(ids.map(exists))).toEqual([false, false, true]);
        expect(await storage.prune(pruneRequest({ limit: 2 }))).toBe(1);
        expect(await storage.prune(pruneRequest({ limit: 2 }))).toBe(0);
      });

      it('leaves other queues alone', async () => {
        const other = await finishOne('completed', { queue: 'other' });

        expect(await storage.prune(pruneRequest())).toBe(0);
        expect(await exists(other)).toBe(true);
      });

      it('frees the idempotency key of a deleted job', async () => {
        const id = await finishOne('completed', { idempotencyKey: 'k' });
        await storage.prune(pruneRequest());

        const again = await storage.enqueue(job({ idempotencyKey: 'k' }));
        expect(again.created).toBe(true);
        expect(again.job.id).not.toBe(id);
      });
    });

    describe('queries', () => {
      it('returns null for unknown or malformed ids', async () => {
        expect(await storage.getJob('424242')).toBeNull();
        expect(await storage.getJob('not-an-id')).toBeNull();
      });

      it('counts jobs per state within a queue', async () => {
        for (let i = 0; i < 4; i++) await storage.enqueue(job());
        await storage.enqueue(job({ queue: 'other' }));
        const [a, b] = await storage.claim(claimRequest({ limit: 3 }));
        await storage.complete(leaseOf(a!), null);
        await storage.fail(leaseOf(b!), { error: 'x', retryInMs: null });

        expect(await storage.countByState('default')).toEqual({
          pending: 1,
          active: 1,
          completed: 1,
          dead: 1,
        });
      });
    });
  });
}
