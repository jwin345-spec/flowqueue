# flowqueue

[![CI](https://github.com/jwin345-spec/flowqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/jwin345-spec/flowqueue/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](./LICENSE)

A durable background job queue for Node.js, with typed job definitions and pluggable storage.
Ships with a PostgreSQL adapter built on `FOR UPDATE SKIP LOCKED` and an in-memory adapter for
tests.

## Why

Most Node.js applications that need background jobs already run PostgreSQL. Adding Redis just to
get a queue means another system to provision, secure, back up and reason about during
incidents. flowqueue keeps jobs in the database you already operate. Because the adapter accepts
any `pg`-compatible client, a job can be enqueued inside the same transaction as the business
write that caused it (see [transactional enqueue](#transactional-enqueue)).

The library is deliberately small. It focuses on getting the hard parts right: leases and crash
recovery, retry policy, fencing of stale workers, and shutdown that does not drop work.

## Quick start

```sh
npm install flowqueue pg
```

```ts
import pg from 'pg';
import { PostgresAdapter, Queue, Worker, defineJob } from 'flowqueue';

const sendWelcomeEmail = defineJob<{ userId: number; to: string }, { messageId: string }>(
  'send-welcome-email',
  { maxAttempts: 5, timeoutMs: 10_000 },
);

const storage = new PostgresAdapter({ pool: new pg.Pool() });
await storage.migrate(); // or apply the files in migrations/ with your own tooling

// Producer
const queue = new Queue({ name: 'emails', storage });
await queue.enqueue(
  sendWelcomeEmail,
  { userId: 42, to: 'ada@example.com' },
  { idempotencyKey: 'welcome:42' },
);

// Consumer
const worker = new Worker({ queue: 'emails', storage, concurrency: 10 });
worker.register(sendWelcomeEmail, async ({ to }, { signal }) => {
  const res = await mailer.send({ to, template: 'welcome', signal });
  return { messageId: res.id };
});

const shutdown = new AbortController();
process.once('SIGTERM', () => shutdown.abort());
await worker.run({ signal: shutdown.signal }); // resolves after in-flight jobs finish
```

A runnable demo with a flaky mail transport lives in [`examples/`](./examples/email-demo.ts):
`npm run example`.

### Transactional enqueue

```ts
const client = await pool.connect();
try {
  await client.query('BEGIN');
  const { rows } = await client.query('INSERT INTO users (email) VALUES ($1) RETURNING id', [to]);
  const txQueue = new Queue({ name: 'emails', storage: new PostgresAdapter({ pool: client }) });
  await txQueue.enqueue(sendWelcomeEmail, { userId: rows[0].id, to });
  await client.query('COMMIT'); // the job becomes visible to workers only now
} catch (error) {
  await client.query('ROLLBACK');
  throw error;
} finally {
  client.release();
}
```

No dual-write problem: either the user and the job both exist, or neither does.

### Retention

Finished jobs stay in storage until you delete them. Run `prune` on a schedule:

```ts
const DAY = 24 * 60 * 60 * 1000;

async function pruneEmails() {
  // Completed jobs are kept for a week, dead ones for 30 days.
  while ((await queue.prune({ olderThanMs: 7 * DAY, limit: 1000 })) === 1000);
  while ((await queue.prune({ olderThanMs: 30 * DAY, states: ['dead'], limit: 1000 })) === 1000);
}
```

Each call deletes at most `limit` jobs (default 1000), oldest first, so clearing a large backlog
never turns into one long transaction. Only `completed` (the default) and `dead` jobs can be
pruned; pending and active jobs are never touched. Age is measured from when the job finished,
using the storage clock.

## API overview

| Export                           | Purpose                                                                                                   |
| -------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `defineJob<P, R>(name, options)` | Declares a job type. Shared by producer and consumer so payload/result types line up.                     |
| `Queue`                          | `enqueue(def, payload, { delayMs, priority, idempotencyKey, maxAttempts })`, `getJob`, `counts`, `prune`. |
| `Worker`                         | `register(def, handler)`, `run({ signal })`, `stop()`.                                                    |
| `PostgresAdapter`                | Accepts any `pg.Pool`-compatible object. `migrate()` creates the schema.                                  |
| `MemoryAdapter`                  | Process-local storage for tests and prototypes.                                                           |
| `StorageAdapter`                 | Interface for custom backends; `test/conformance` defines the contract.                                   |
| `UnrecoverableError`             | Throw from a handler to dead-letter immediately, skipping remaining attempts.                             |
| `exponentialBackoff`             | The default retry policy, exported for reuse.                                                             |

**Job options** (definition-level, overridable per enqueue where it makes sense): `maxAttempts`
(default 3), `priority` (higher first, default 0), `timeoutMs`, `backoff`
(`{ baseMs, maxMs }` or `(attempt) => ms`).

**Worker options**: `concurrency` (1), `leaseMs` (30s), `pollIntervalMs` (1s), `timeoutMs`,
`backoff`, `shutdownTimeoutMs` (wait forever by default), `workerId`, `metrics`.

**Handlers** receive `(payload, { job, attempt, signal })`. The signal aborts on timeout, on lost
lease and on forced shutdown; pass it to `fetch`, database clients and SDKs so cancellation is
real rather than cosmetic.

**Events.** `Queue` emits `enqueued`. `Worker` emits `started`, `completed`, `failed` (every
failed attempt, with `willRetry`), `retried`, `dead`, and `error` for infrastructure problems
such as storage outages or lost leases. A throwing listener never disrupts job processing.

**Metrics.** Pass `metrics: { increment, timing }` to either class to export counters
(`jobs.enqueued`, `jobs.completed`, `jobs.dead`, ...) and timings (`jobs.duration`, `jobs.wait`)
to StatsD, Prometheus or OpenTelemetry.

## Delivery guarantees

flowqueue provides **at-least-once** execution.

A job is leased to one worker at a time. While the handler runs, the worker renews the lease
every `leaseMs / 3`. If the process crashes, the lease expires and another worker reclaims the
job. That is what makes the queue durable, and it is also why a handler can run more than once.
A worker can complete an email send and then die before recording the result. A network
partition can stall lease renewal long enough for a second worker to take over while the first
is still running.

Exactly-once execution is not claimed because it cannot be provided by a queue alone when
handlers have side effects in other systems. The job table and the email provider (or payment
API, or search index) do not share a transaction, so there is always a window between "side
effect happened" and "completion recorded". Systems that advertise exactly-once either narrow
the definition to their own storage or quietly drop the crash case.

What flowqueue does provide:

- **Fencing.** Each claim issues a fresh lease token. A worker that lost its lease cannot
  complete, fail or renew the job; its writes are rejected and reported as `LeaseLostError`.
- **Idempotent enqueueing.** `idempotencyKey` dedupes producers (retried HTTP requests,
  replayed events) at the database level with a unique index.
- **Bounded retries.** After `maxAttempts`, a job moves to `dead` with its last error, including
  jobs whose final attempt stalled because the worker crashed.

Make handlers idempotent: pass `job.id` as an idempotency key to downstream APIs, use upserts,
or record processed ids in the same transaction as the effect.

## Design notes

### `SKIP LOCKED` vs. advisory locks

Workers claim jobs with a single statement:

```sql
WITH candidates AS (
  SELECT id FROM flowqueue_jobs
  WHERE queue = $1 AND (ready OR lease expired)
  ORDER BY priority DESC, run_at, id
  LIMIT $n
  FOR UPDATE SKIP LOCKED
)
UPDATE flowqueue_jobs ... FROM candidates ... RETURNING *;
```

`SKIP LOCKED` lets concurrent workers pass over rows another transaction has locked instead of
blocking on them, so N workers claim N different batches without contention. The lock lives only
for the duration of this short statement; ownership afterwards is represented by the lease
columns, not by a held lock or open transaction.

Advisory locks (`pg_try_advisory_lock`) were considered and rejected:

- **Session-scoped.** They belong to a connection, so a worker must pin a pooled connection for
  the whole job. That caps concurrency at pool size and breaks behind transaction-mode poolers
  such as PgBouncer.
- **Not tied to rows.** Locks are keyed by integers outside the table, so selection and locking
  are separate steps, which leads to races or `LIMIT`-then-lock loops that waste queries.
- **Invisible state.** A crashed holder's lock disappears with its session, but nothing in the
  table records that work was in progress. Leases are queryable, which makes stalled jobs
  observable and recoverable.

Holding a row lock (`FOR UPDATE`) for the whole job duration has the same pooling problem as
advisory locks and turns long jobs into long transactions that hold back vacuum. Short claim
statements plus leases avoid both.

### Other decisions

- **Database clock.** Delays, leases and retry times are computed with `now()` in PostgreSQL, so
  clock skew between worker hosts cannot cause premature reclaims.
- **Retry policy lives in the worker**, not the database. The adapter only records "retry in N ms"
  or "dead". Policies can change without migrations, and the adapter contract stays small.
- **Full-jitter backoff.** Retries are drawn uniformly from `[0, min(max, base * 2^n))`. Jobs that
  failed together during an outage do not retry in lockstep.
- **Structural `pg` typing.** The adapter depends on a one-method `PgQueryable` interface that
  `pg.Pool` satisfies (checked at compile time in the test suite). `pg` stays a bring-your-own
  dependency.

See [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) for the job state machine and component
overview.

## Trade-offs and limitations

- **Polling, not push.** Idle workers poll every `pollIntervalMs`. Latency is bounded by that
  interval, and many idle workers add steady, cheap query load.
- **Throughput ceiling.** A PostgreSQL queue is comfortable from tens to low thousands of jobs per
  second, depending on hardware and job size. Beyond that, a log-based broker is the better
  tool.
- **Table growth.** Completed and dead jobs are retained until you delete them. Nothing prunes
  automatically; schedule [`queue.prune()`](#retention) yourself. High churn also needs sensible
  autovacuum settings.
- **Idempotency keys live as long as the job row.** Once a job is pruned, its key can be reused.
- **Timeouts are cooperative.** A timed-out handler's slot is freed and the attempt is recorded
  as failed, but JavaScript cannot kill a running promise. Handlers must honour `signal`.
- **Test coverage of contention.** The PostgreSQL suite runs on PGlite, a single-connection
  embedded Postgres. It verifies SQL and semantics but not multi-session lock contention, which
  should also be load-tested against a real server.

## Roadmap

- `LISTEN/NOTIFY` wake-ups to cut idle latency without faster polling.
- Automatic retention: `removeOnComplete`, and workers that prune on an interval.
- Recurring jobs (cron) with single-instance scheduling.
- Bulk enqueue, and a first-class `queue.withTransaction(client)` helper.
- Dead-letter tooling: requeue and inspect APIs.
- OpenTelemetry tracing integration.

## License

[MIT](./LICENSE)
