# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-07-08

### Added

- Durable job queue on a single Postgres table: `SKIP LOCKED` claiming, priorities, delayed jobs, batches, crash recovery.
- Multi-level rate limiting — per topic and per scope — each with one or more sliding windows.
- Retries with exponential backoff; `err.retry = false` and `err.retryAfterMs` conventions.
- Awaitable results: `run()` and `getResult()`.
- Handler timeouts and worker lifecycle events.
- Options validated at `createWorker` — an invalid topic, rate window, or numeric option throws immediately.
- Zero runtime dependencies; bring your own `pg`-compatible client.

[unreleased]: https://github.com/Bayramooov/pg-throttle/compare/0.1.0...HEAD
[0.1.0]: https://github.com/Bayramooov/pg-throttle/releases/tag/0.1.0
