import { describe, expect, it } from 'vitest';
import { FlowQueueError, JobTimeoutError, UnrecoverableError, formatError } from '../src/index.js';

describe('errors', () => {
  it('names subclasses after their constructor', () => {
    const error = new JobTimeoutError(250);
    expect(error).toBeInstanceOf(FlowQueueError);
    expect(error.name).toBe('JobTimeoutError');
    expect(error.timeoutMs).toBe(250);
    expect(new UnrecoverableError('nope').name).toBe('UnrecoverableError');
  });

  it('formats arbitrary thrown values', () => {
    expect(formatError(new Error('boom'))).toMatch(/^Error: boom/);
    expect(formatError('plain string')).toBe('plain string');
    expect(formatError({ code: 42 })).toBe('{"code":42}');
    expect(formatError(undefined)).toBe('undefined');

    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(formatError(circular)).toBe('[object Object]');
  });

  it('truncates very long messages', () => {
    const formatted = formatError('x'.repeat(20_000));
    expect(formatted.length).toBeLessThanOrEqual(8_001);
    expect(formatted.endsWith('…')).toBe(true);
  });
});
