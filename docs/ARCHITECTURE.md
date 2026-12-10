# Architecture

## Components

```mermaid
flowchart LR
    P[Producer code] -->|enqueue| Q[Queue]
    Q -->|NewJob| S[(StorageAdapter)]
    W[Worker] -->|claim / renewLease| S
    W -->|complete / fail / release| S
    W -->|payload, context| H[Job handler]
    Q -.->|events, metrics| O[Observability]
    W -.->|events, metrics| O
    S --- M[MemoryAdapter]
    S --- PG[PostgresAdapter]
```

- **`defineJob`** produces an inert, typed descriptor. It carries no behaviour; it lets `Queue` and
  `Worker` agree on payload and result types at compile time.
- **`Queue`** validates options, resolves defaults (call > definition > queue) and writes the job.
- **`Worker`** owns all policy: concurrency, leases, timeouts, retries and shutdown.
- **`StorageAdapter`** is a deliberately narrow persistence contract. Adapters store state
  transitions; they make no policy decisions. The conformance suite in
  `test/conformance/storage-conformance.ts` defines the contract executably.

## Job state machine

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue
    pending --> active: claim (runAt <= now)<br/>attempts += 1, new lease token
    active --> completed: handler resolves
    active --> pending: handler fails, attempts < maxAttempts<br/>runAt = now + backoff
    active --> dead: attempts exhausted<br/>or UnrecoverableError
    active --> pending: release (shutdown deadline)<br/>attempts -= 1
    active --> active: lease expired, reclaimed by another worker<br/>attempts += 1, new lease token
    active --> dead: reclaimed after final attempt stalled<br/>(StalledJobError)
    completed --> [*]: prune
    dead --> [*]: prune
```

There is no separate `scheduled` or `retrying` state. A pending job with `runAt` in the future is
scheduled, and a pending job with `attempts > 0` is awaiting retry. Fewer states means fewer
transitions to get wrong in each adapter.

## Lifecycle of an attempt

```mermaid
sequenceDiagram
    participant W as Worker
    participant S as Storage
    participant H as Handler
    W->>S: claim(limit = free slots)
    S-->>W: jobs + lease tokens
    W->>H: run(payload, { signal })
    loop every leaseMs / 3
        W->>S: renewLease(token)
        S-->>W: held? (false => abort handler, discard outcome)
    end
    alt success
        H-->>W: result
        W->>S: complete(token, result)
    else failure or timeout
        H-->>W: error
        W->>S: fail(token, retryInMs | null)
    end
```

Every write after the claim is guarded by `id`, `lease_token` and `state = 'active'`. A worker
that has been fenced out by a reclaim cannot overwrite the new holder's outcome.

## Shutdown

1. The `AbortSignal` passed to `run()` aborts, or `stop()` is called.
2. Polling stops. Jobs returned by a claim that was already in flight are released immediately.
3. In-flight handlers are awaited, with lease renewal still running.
4. If `shutdownTimeoutMs` elapses first, each remaining handler's signal is aborted with
   `WorkerShutdownError`, and its job is released back to `pending` without consuming an
   attempt. `run()` then resolves.

## Failure modes

| Failure                            | Outcome                                                                    |
| ---------------------------------- | -------------------------------------------------------------------------- |
| Worker process crashes             | Lease expires; job is reclaimed. On the final attempt it is dead-lettered. |
| Storage unavailable during claim   | `error` event; worker backs off for `pollIntervalMs` and retries.          |
| Storage unavailable during renewal | `error` event; renewal keeps retrying until the lease is reported lost.    |
| Storage unavailable when recording | `error` event; lease lapses and the job is retried (at-least-once).        |
| Handler ignores its abort signal   | Slot is freed anyway; the stray promise's outcome is discarded.            |
| Listener or metrics hook throws    | Routed to `error`; never interrupts processing.                            |
