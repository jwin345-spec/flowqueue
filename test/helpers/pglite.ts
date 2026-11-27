import { PGlite } from '@electric-sql/pglite';
import type { PgQueryable } from '../../src/index.js';

/**
 * Wraps an in-process PGlite instance in the `pg.Pool`-shaped interface the
 * adapter expects, so the PostgreSQL code path runs without a server.
 *
 * PGlite is a single connection, so it exercises the SQL and its semantics but
 * not true concurrent contention between `SKIP LOCKED` sessions.
 */
export function pgliteQueryable(db: PGlite): PgQueryable {
  return {
    async query(text, values) {
      const result = await db.query(text, values);
      return { rows: result.rows };
    },
  };
}

export async function createPglite(): Promise<PGlite> {
  return PGlite.create();
}
