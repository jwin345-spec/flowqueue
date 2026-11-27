import { vi } from 'vitest';

/** Advances fake timers in small steps until `predicate` holds. */
export async function advanceUntil(
  predicate: () => boolean,
  { stepMs = 10, maxMs = 120_000 }: { stepMs?: number; maxMs?: number } = {},
): Promise<void> {
  let elapsed = 0;
  while (!predicate()) {
    if (elapsed >= maxMs) throw new Error(`Condition not met within ${maxMs}ms of fake time`);
    await vi.advanceTimersByTimeAsync(stepMs);
    elapsed += stepMs;
  }
}

/** Real-time sleep, for tests against storage with its own clock. */
export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Real-time polling until `predicate` resolves truthy. */
export async function eventually(
  predicate: () => boolean | Promise<boolean>,
  { intervalMs = 10, timeoutMs = 10_000 }: { intervalMs?: number; timeoutMs?: number } = {},
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error(`Condition not met within ${timeoutMs}ms`);
    await sleep(intervalMs);
  }
}
