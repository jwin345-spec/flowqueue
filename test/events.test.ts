import { afterEach, describe, expect, it, vi } from 'vitest';
import { TypedEmitter } from '../src/index.js';

interface TestEvents {
  ping: { n: number };
  error: unknown;
}

class TestEmitter extends TypedEmitter<TestEvents> {
  fire<K extends keyof TestEvents>(event: K, payload: TestEvents[K]): void {
    this.emit(event, payload);
  }
}

afterEach(() => {
  vi.restoreAllMocks();
});

describe('TypedEmitter', () => {
  it('delivers payloads to subscribers until they unsubscribe', () => {
    const emitter = new TestEmitter();
    const listener = vi.fn();
    const unsubscribe = emitter.on('ping', listener);

    emitter.fire('ping', { n: 1 });
    unsubscribe();
    emitter.fire('ping', { n: 2 });

    expect(listener.mock.calls).toEqual([[{ n: 1 }]]);
    expect(emitter.listenerCount('ping')).toBe(0);
  });

  it('routes listener exceptions to error listeners without skipping others', () => {
    const emitter = new TestEmitter();
    const errors: unknown[] = [];
    const after = vi.fn();
    emitter.on('error', (error) => errors.push(error));
    emitter.on('ping', () => {
      throw new Error('bad listener');
    });
    emitter.on('ping', after);

    expect(() => {
      emitter.fire('ping', { n: 1 });
    }).not.toThrow();
    expect(after).toHaveBeenCalledOnce();
    expect(errors).toEqual([new Error('bad listener')]);
  });

  it('turns unhandled errors into process warnings instead of throwing', () => {
    const warn = vi.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    const emitter = new TestEmitter();
    emitter.on('ping', () => {
      throw new Error('nobody listening');
    });

    expect(() => {
      emitter.fire('ping', { n: 1 });
    }).not.toThrow();
    expect(warn).toHaveBeenCalledWith(new Error('nobody listening'), {
      code: 'FLOWQUEUE_UNHANDLED_ERROR',
    });
  });
});
