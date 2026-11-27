export type CounterMetric =
  | 'jobs.enqueued'
  | 'jobs.deduplicated'
  | 'jobs.started'
  | 'jobs.completed'
  | 'jobs.failed'
  | 'jobs.retried'
  | 'jobs.dead';

export type TimingMetric =
  /** Handler execution time. */
  | 'jobs.duration'
  /** Time between a job becoming runnable (`runAt`) and a worker starting it. */
  | 'jobs.wait';

export interface MetricTags {
  readonly queue: string;
  readonly job: string;
}

/**
 * Optional hook for exporting metrics to StatsD, Prometheus, OpenTelemetry, etc.
 * Both methods are optional and must be synchronous and cheap; exceptions are
 * caught and reported through the owner's `error` event.
 */
export interface MetricsHook {
  increment?(metric: CounterMetric, tags: MetricTags): void;
  timing?(metric: TimingMetric, valueMs: number, tags: MetricTags): void;
}

export interface MetricsRecorder {
  increment(metric: CounterMetric, tags: MetricTags): void;
  timing(metric: TimingMetric, valueMs: number, tags: MetricTags): void;
}

export function createMetricsRecorder(
  hook: MetricsHook | undefined,
  onError: (error: unknown) => void,
): MetricsRecorder {
  return {
    increment(metric, tags) {
      try {
        hook?.increment?.(metric, tags);
      } catch (error) {
        onError(error);
      }
    },
    timing(metric, valueMs, tags) {
      try {
        hook?.timing?.(metric, valueMs, tags);
      } catch (error) {
        onError(error);
      }
    },
  };
}
