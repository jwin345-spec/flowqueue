import { readdir, readFile } from 'node:fs/promises';
import type { PGlite } from '@electric-sql/pglite';
import { Pool } from 'pg';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  PostgresAdapter,
  Queue,
  SCHEMA_SQL,
  Worker,
  defineJob,
  type PgQueryable,
} from '../src/index.js';
import { describeStorageConformance } from './conformance/storage-conformance.js';
import { createPglite, pgliteQueryable } from './helpers/pglite.js';
import { eventually } from './helpers/timers.js';

let db: PGlite;
let adapter: PostgresAdapter;

beforeAll(async () => {
  db = await createPglite();
  adapter = new PostgresAdapter({ pool: pgliteQueryable(db) });
  await adapter.migrate();
});

afterAll(async () => {
  await db.close();
});

async function freshAdapter(): Promise<PostgresAdapter> {
  await db.exec('TRUNCATE flowqueue_jobs RESTART IDENTITY');
  return adapter;
}

describeStorageConformance('PostgresAdapter', freshAdapter);

describe('PostgresAdapter', () => {
  it('accepts a pg.Pool without wrapping', async () => {
    const pool = new Pool({ max: 1 });
    const queryable: PgQueryable = pool;
    expect(new PostgresAdapter({ pool: queryable })).toBeInstanceOf(PostgresAdapter);
    await pool.end();
  });

  it('migrates idempotently', async () => {
    await expect(adapter.migrate()).resolves.toBeUndefined();
  });

  it('ships migration files identical to the embedded schema', async () => {
    const directory = new URL('../migrations/', import.meta.url);
    const names = (await readdir(directory)).sort();
    const scripts = await Promise.all(
      names.map(async (name) => {
        const file = await readFile(new URL(name, directory), 'utf8');
        return file
          .replace(/\r\n/g, '\n')
          .split('\n')
          .filter((line) => !line.startsWith('--'))
          .join('\n')
          .trimStart();
      }),
    );
    expect(scripts.join('\n')).toBe(SCHEMA_SQL);
  });

  it('runs jobs end to end through Queue and Worker', async () => {
    const storage = await freshAdapter();
    const double = defineJob<{ n: number }, number>('double');
    const queue = new Queue({ name: 'math', storage });
    const worker = new Worker({ queue: 'math', storage, concurrency: 2, pollIntervalMs: 20 });
    worker.register(double, ({ n }) => n * 2);

    const results = await Promise.all([1, 2, 3].map((n) => queue.enqueue(double, { n })));
    const running = worker.run();
    await eventually(async () => (await queue.counts()).completed === 3);
    await worker.stop();
    await running;

    const stored = await Promise.all(results.map(({ job }) => queue.getJob(double, job.id)));
    expect(stored.map((job) => job?.result)).toEqual([2, 4, 6]);
  });
});
