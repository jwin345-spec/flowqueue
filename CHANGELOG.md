# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - Unreleased

### Added

- `Queue` producer with delayed jobs, priorities, idempotency keys and per-job `maxAttempts`.
- `Worker` consumer with bounded concurrency, per-attempt timeouts, lease renewal, and graceful
  shutdown driven by `AbortSignal` with an optional forced-shutdown deadline.
- Typed job definitions via `defineJob<Payload, Result>()`.
- Exponential backoff with full jitter; custom backoff functions; `UnrecoverableError` to skip
  retries; dead-letter state once attempts are exhausted.
- Crash recovery: expired leases are reclaimed, and a job whose final attempt stalled is
  dead-lettered with `StalledJobError`.
- `StorageAdapter` contract with `MemoryAdapter` and `PostgresAdapter`
  (`FOR UPDATE SKIP LOCKED`, database-clock timestamps, lease-token fencing).
- SQL migration `migrations/001_init.sql` and `PostgresAdapter#migrate()`.
- Lifecycle events (`enqueued`, `started`, `completed`, `failed`, `retried`, `dead`, `error`) and
  an optional metrics hook.
- Shared adapter conformance suite run against both adapters (PostgreSQL via PGlite).
- `Queue#prune()` for age-based retention: deletes completed and/or dead jobs in bounded
  batches, backed by a new index in `migrations/002_retention_index.sql`. Custom adapters must
  implement `StorageAdapter#prune`.
