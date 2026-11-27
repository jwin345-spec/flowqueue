import { describe, expect, it } from 'vitest';
import { DEFAULT_BACKOFF, exponentialBackoff, resolveBackoff } from '../src/index.js';

const almostOne = () => 0.999_999;

describe('exponentialBackoff', () => {
  it('doubles the ceiling with each attempt', () => {
    const ceilings = [1, 2, 3, 4, 5].map((attempt) =>
      exponentialBackoff(attempt, { baseMs: 100, maxMs: 1_000_000 }, almostOne),
    );
    expect(ceilings).toEqual([99, 199, 399, 799, 1599]);
  });

  it('applies full jitter across [0, ceiling)', () => {
    expect(exponentialBackoff(3, { baseMs: 100 }, () => 0)).toBe(0);
    expect(exponentialBackoff(3, { baseMs: 100 }, () => 0.5)).toBe(200);
  });

  it('never exceeds maxMs, even for very large attempt numbers', () => {
    expect(exponentialBackoff(10, { baseMs: 100, maxMs: 5_000 }, almostOne)).toBe(4_999);
    expect(exponentialBackoff(5_000, { baseMs: 100, maxMs: 5_000 }, almostOne)).toBe(4_999);
  });

  it('stays within bounds with the default random source', () => {
    for (let i = 0; i < 1_000; i++) {
      const delay = exponentialBackoff(4, { baseMs: 50 });
      expect(delay).toBeGreaterThanOrEqual(0);
      expect(delay).toBeLessThan(400);
    }
  });

  it('uses sensible defaults', () => {
    expect(exponentialBackoff(1, {}, almostOne)).toBe(DEFAULT_BACKOFF.baseMs - 1);
    expect(exponentialBackoff(100, {}, almostOne)).toBe(DEFAULT_BACKOFF.maxMs - 1);
  });

  it.each([0, -1, 1.5, Number.NaN])('rejects attempt %s', (attempt) => {
    expect(() => exponentialBackoff(attempt)).toThrow(RangeError);
  });

  it('rejects invalid options', () => {
    expect(() => exponentialBackoff(1, { baseMs: -1 })).toThrow(RangeError);
    expect(() => exponentialBackoff(1, { maxMs: Number.POSITIVE_INFINITY })).toThrow(RangeError);
  });
});

describe('resolveBackoff', () => {
  it('passes custom functions through unchanged', () => {
    const custom = (attempt: number) => attempt * 10;
    expect(resolveBackoff(custom)).toBe(custom);
  });

  it('turns options into an exponential policy', () => {
    const policy = resolveBackoff({ baseMs: 0 });
    expect(policy(1)).toBe(0);
    expect(policy(7)).toBe(0);
  });
});
