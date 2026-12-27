# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-28

What breaks, and what to do about it: [MIGRATION.md](MIGRATION.md). The table is unchanged.

### Removed

- `run()` and `getResult()`.
- Adding a job to another topic. A worker adds jobs to its own topic only.

### Changed

- Node.js 22 or newer is required.
- A job interrupted by a crash or a lost write spends a retry. It used to run again without limit.
- A failed outcome write is tried once more before the job counts as interrupted.
- Database errors reach `onError` as `pg-throttle: loop error (topic=…)`.
- `addBatch` takes at most 10,000 jobs.
- With a `scopeRate`, a poll no longer ranks the whole backlog.

### Added

- `schema` option for `createWorker` and `setup`.
- README: [Choosing rates](README.md#choosing-rates).
- Tests with 100% coverage, CI, a publish workflow, Dependabot, `SECURITY.md`.

### Fixed

- A result with a NUL character or half an emoji could not be stored, and the job ran again forever.
- A huge `err.retryAfterMs` left the job unrecorded. It is now clamped to 0–365 days.
- A `handlerTimeoutMs` above 2³¹−1 ms timed every job out at once.
- A `retryLimit` above 32,767 overflowed the `retry_count` column. It now throws.
- A `topic` that is not a string was accepted. It now throws.
- A job whose outcome could not be written stayed `R` until the next restart.
- A worker started while the database was down reported one error and stopped.
- A rejecting async listener or `onError` ended the process. A throwing `onError` ended the worker's loop.
- A rate window that had held hundreds of thousands of starts froze the event loop while it emptied.

### Security

- Stored error messages are cut to 1,000 characters, and passwords in URLs are masked.
- A result with a cycle is stored as `"[Unserializable]"`. The partial copy 0.1 kept could carry request headers and tokens.
- With `schema` set, a table planted on `search_path` can't shadow `throttle_jobs`.

## [0.1.0] - 2026-07-08

### Added

- Durable job queue on a single Postgres table: `SKIP LOCKED` claiming, priorities, delayed jobs, batches, crash recovery.
- Multi-level rate limiting — per topic and per scope — each with one or more sliding windows.
- Retries with exponential backoff; `err.retry = false` and `err.retryAfterMs` conventions.
- Awaitable results: `run()` and `getResult()`.
- Handler timeouts and worker lifecycle events.
- Options validated at `createWorker` — an invalid topic, rate window, or numeric option throws immediately.
- Zero runtime dependencies; bring your own `pg`-compatible client.

[unreleased]: https://github.com/Bayramooov/pg-throttle/compare/0.2.0...HEAD
[0.2.0]: https://github.com/Bayramooov/pg-throttle/compare/0.1.0...0.2.0
[0.1.0]: https://github.com/Bayramooov/pg-throttle/releases/tag/0.1.0
