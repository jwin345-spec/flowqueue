import { describe, expect, it } from 'vitest';
import { MemoryAdapter } from '../src/index.js';
import { describeStorageConformance } from './conformance/storage-conformance.js';

describeStorageConformance('MemoryAdapter', () => Promise.resolve(new MemoryAdapter()));

describe('MemoryAdapter', () => {
  it('isolates stored records from caller mutation', async () => {
    const storage = new MemoryAdapter();
    const payload = { tags: ['a'] };
    const { job } = await storage.enqueue({
      queue: 'q',
      name: 'task',
      payload,
      priority: 0,
      maxAttempts: 1,
      delayMs: 0,
      idempotencyKey: null,
    });

    payload.tags.push('mutated');
    (job.payload as { tags: string[] }).tags.push('mutated');

    const stored = await storage.getJob(job.id);
    expect(stored!.payload).toEqual({ tags: ['a'] });
  });
});
