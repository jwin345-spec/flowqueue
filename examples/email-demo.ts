/**
 * Sends welcome emails through a deliberately unreliable mail transport to
 * show retries, idempotent enqueueing, dead-lettering and graceful shutdown.
 *
 *   npm run example
 *
 * Uses the in-memory adapter so it runs anywhere. To run against PostgreSQL,
 * swap the storage for:
 *
 *   const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
 *   const storage = new PostgresAdapter({ pool });
 *   await storage.migrate();
 */
import { MemoryAdapter, Queue, UnrecoverableError, Worker, defineJob } from '../src/index.js';

interface WelcomeEmail {
  readonly userId: number;
  readonly to: string;
}

interface Delivery {
  readonly messageId: string;
}

const sendWelcomeEmail = defineJob<WelcomeEmail, Delivery>('send-welcome-email', {
  maxAttempts: 4,
  timeoutMs: 2_000,
  backoff: { baseMs: 200, maxMs: 2_000 },
});

/** Stand-in for an SMTP or HTTP mail provider that fails a third of the time. */
async function deliver(email: WelcomeEmail, signal: AbortSignal): Promise<Delivery> {
  if (!email.to.includes('@')) throw new UnrecoverableError(`Invalid address: ${email.to}`);
  await new Promise((resolve) => setTimeout(resolve, 50 + Math.random() * 100));
  signal.throwIfAborted();
  if (Math.random() < 0.33) throw new Error('421 Service temporarily unavailable');
  return { messageId: `msg-${email.userId}-${Date.now().toString(36)}` };
}

async function main(): Promise<void> {
  const storage = new MemoryAdapter();
  const queue = new Queue({ name: 'emails', storage });
  const worker = new Worker({ queue: 'emails', storage, concurrency: 3, pollIntervalMs: 100 });

  worker.register(sendWelcomeEmail, (email, { signal }) => deliver(email, signal));

  worker.on('retried', ({ job, delayMs }) => {
    console.log(`  retry   #${job.id} attempt ${job.attempts} failed, next in ${delayMs}ms`);
  });
  worker.on('completed', ({ job, durationMs }) => {
    console.log(
      `  sent    #${job.id} to ${(job.payload as WelcomeEmail).to} in ${durationMs.toFixed(0)}ms`,
    );
  });
  worker.on('dead', ({ job }) => {
    console.log(`  dead    #${job.id}: ${job.lastError?.split('\n')[0] ?? 'unknown error'}`);
  });
  worker.on('error', (error) => {
    console.error('  worker error', error);
  });

  const users = [
    { userId: 1, to: 'ada@example.com' },
    { userId: 2, to: 'grace@example.com' },
    { userId: 3, to: 'linus@example.com' },
    { userId: 4, to: 'not-an-email' },
    { userId: 5, to: 'barbara@example.com' },
  ];

  console.log('Enqueueing welcome emails (each twice, to show idempotency)...');
  for (const user of users) {
    for (let i = 0; i < 2; i++) {
      const { job, created } = await queue.enqueue(sendWelcomeEmail, user, {
        idempotencyKey: `welcome:${user.userId}`,
      });
      if (!created) console.log(`  dedup   #${job.id} already queued for user ${user.userId}`);
    }
  }

  const shutdown = new AbortController();
  process.once('SIGINT', () => {
    shutdown.abort();
  });
  const running = worker.run({ signal: shutdown.signal });

  while (!shutdown.signal.aborted) {
    const counts = await queue.counts();
    if (counts.pending === 0 && counts.active === 0) break;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  shutdown.abort();
  await running;

  console.log('Final counts:', await queue.counts());
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
