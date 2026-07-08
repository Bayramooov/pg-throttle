# pg-throttle

Durable job queue in your Postgres with multi-level, multi-window rate limiting. No Redis, no broker, zero dependencies.

Built for APIs with layered limits — a Telegram bot, for example, may send 30 messages per second overall but only 1 per second to any single chat. pg-throttle enforces both layers at full speed, each with as many sliding windows as you need, and the queue is a single Postgres table, so jobs survive restarts and crashes.

## Install

```sh
npm install pg-throttle
```

CommonJS, works from both `require` and `import`. No runtime dependencies — bring any `pg`-compatible client: a `Pool`, a `Client`, or anything with `query(text, params)` returning `{ rows, rowCount }`. Postgres 9.5 or newer — claiming relies on `SKIP LOCKED`.

## Quickstart

```js
import { Pool } from 'pg';
import { createWorker, setup } from 'pg-throttle';

const db = new Pool({ connectionString: process.env.DATABASE_URL });
await setup(db); // creates the throttle_jobs table (or run the DDL yourself — see Table)

const worker = createWorker(db, {
  topic: 'BOT1',
  topicRate: { max: 30, windowMs: 1000 }, // 30 msg/s for the whole bot
  scopeRate: { max: 1, windowMs: 1000 },  // 1 msg/s per chat
  handler: (job) => bot.sendMessage(job.scope, job.data.text),
});

worker.start();
await worker.addJob({ scope: '349871234', data: { text: 'hello' } });
```

Run **one worker per topic** across all your processes. Different topics — one per bot, per API, per pipeline — each get their own worker and independent limits.

## API

### `setup(db)`

Creates the `throttle_jobs` table and its indexes. `IF NOT EXISTS` — safe to re-run. The DDL is sent as one multi-statement query; drivers that only speak the extended protocol (some serverless drivers and poolers) reject that — run the SQL from [Table](#table) yourself there.

### `createWorker(db, options)`

| option             | default         |                                                                       |
| ------------------ | --------------- | --------------------------------------------------------------------- |
| `topic`            | `'DEFAULT'`     | queue name — `A–Z 0–9 _ . : -`, max 64 chars                          |
| `handler`          | required        | `(job) => result`, sync or async; the return value becomes the job's result |
| `topicRate`        | —               | rate for the topic as a whole                                          |
| `scopeRate`        | —               | rate applied per distinct `scope` value                                |
| `batchSize`        | `200`           | rows claimed per poll (30–500)                                         |
| `concurrency`      | `10`            | parallel handlers (1–batchSize)                                        |
| `retryLimit`       | `3`             | retries after the first attempt                                        |
| `retryDelayMs`     | `5000`          | retry backoff base — doubles per retry, capped at 5 min                |
| `handlerTimeoutMs` | `600000`        | frees the slot when a handler hangs; `0` disables                      |
| `onError`          | `console.error` | receives operational errors (DB hiccups, throwing listeners)           |

Invalid options throw at `createWorker`.

A rate is `{ max, windowMs }` or an array of them — a job runs only when every window has room:

```js
topicRate: [{ max: 30, windowMs: 1000 }, { max: 1000, windowMs: 60_000 }]
```

Jobs without a `scope` skip `scopeRate` entirely. With a `scopeRate` set, each poll ranks the topic's whole pending backlog to cap rows per scope — fine into the tens of thousands of pending rows, but keep multi-million-row backlogs on topics without one.

### Worker

- `start()` / `stop()` — `stop()` waits for in-flight handlers, then releases claimed jobs back to pending.
- `addJob({ scope?, data?, priority?, startAfter?, topic?, batchId? })` → `id`. Higher `priority` runs first, FIFO within equal priority; `startAfter` delays the job. `scope` has the same charset as `topic`; `batchId` is any UUID.
- `addBatch(jobs)` → `{ batchId, ids }` — one insert for many jobs, sharing a generated `batchId` (a job's own `batchId` wins). Six bind params per job against Postgres's 65,535-param cap — chunk batches past ~10,000 jobs, reusing one `batchId` across chunks to keep them a single batch.
- `run(job, { timeoutMs }?)` → the handler's result — enqueue and await in one call. Always runs on the worker's own topic; throws if the worker is stopped.
- `getResult(id, { timeoutMs }?)` → result — awaits a pending job (rejects unless called on the job's running worker), or reads a finished one from the table any time later. Rejects with the job's error if it failed. Without `timeoutMs`, both `run` and `getResult` wait indefinitely.
- `wake()` — trigger an immediate poll, e.g. after inserting rows from another process.
- `on` / `off` / `once` — events: `started`, `active(job)`, `completed(job, result)`, `retrying(job, err, delayMs)`, `failed(job, err)`, `stopped`.

The `job` your handler and listeners receive is the full row, camel-cased: `{ id, topic, scope, data, priority, status, retryCount, startAfter, result, batchId, createdAt, startedAt, completedAt }`.

### Failures and retries

A throwing handler is retried with exponential delay until `retryLimit` is exhausted, then the job is marked failed. Two properties on the thrown error adjust this:

```js
err.retry = false;       // don't retry — fail now (bad input, permanent errors)
err.retryAfterMs = 5000; // schedule the next attempt yourself (e.g. from a 429 Retry-After header)
```

Results and error summaries (`name`, `message`) are stored as JSON in the row; a result JSON can't represent is degraded in storage — BigInts become strings, repeated references become `"[Circular]"` — while `run()` and listeners still receive the original value.

## Table

`setup(db)` runs exactly this — or run it yourself with your migration tool:

```sql
CREATE TABLE IF NOT EXISTS throttle_jobs (
  id           bigserial   NOT NULL PRIMARY KEY,
  topic        text        NOT NULL DEFAULT 'DEFAULT',
  scope        text,
  data         jsonb       NOT NULL DEFAULT '{}',
  priority     smallint    NOT NULL DEFAULT 0,
  status       char(1)     NOT NULL DEFAULT 'P',
  retry_count  smallint    NOT NULL DEFAULT 0,
  start_after  timestamptz,
  result       jsonb,
  batch_id     uuid,
  created_at   timestamptz NOT NULL DEFAULT now(),
  started_at   timestamptz,
  completed_at timestamptz,
  CONSTRAINT throttle_jobs_topic_chk  CHECK (topic ~ '^[A-Z0-9_.:-]{1,64}$'),
  CONSTRAINT throttle_jobs_scope_chk  CHECK (scope IS NULL OR scope ~ '^[A-Z0-9_.:-]{1,64}$'),
  CONSTRAINT throttle_jobs_status_chk CHECK (status IN ('P','R','C','F')),
  CONSTRAINT throttle_jobs_retry_chk  CHECK (retry_count >= 0)
);
CREATE INDEX IF NOT EXISTS throttle_jobs_claim_idx
  ON throttle_jobs (topic, priority DESC, created_at, id) WHERE status = 'P';
CREATE INDEX IF NOT EXISTS throttle_jobs_scope_idx
  ON throttle_jobs (topic, scope, priority DESC, created_at, id) WHERE status = 'P';
CREATE INDEX IF NOT EXISTS throttle_jobs_recover_idx
  ON throttle_jobs (topic) WHERE status = 'R';
```

The table is yours, except its name, columns, and constraints — the worker depends on those. `throttle_jobs_scope_idx` only serves workers with a `scopeRate` — drop it if you never set one. Extra indexes and retention are up to you; pg-throttle never deletes rows, so prune finished jobs on your own schedule:

```sql
DELETE FROM throttle_jobs WHERE status IN ('C','F') AND completed_at < now() - interval '7 days';
```

## Semantics

- **One worker per topic, globally.** Rate limits are enforced in-process, and a starting worker reclaims every running job of its topic. Many workers are fine — one per topic, in any process.
- **Limits reset on restart.** Sliding windows live in process memory — after a crash-restart, the first window can briefly exceed the limit.
- **At-least-once.** If the process dies between finishing a handler and recording the result, the job runs again after restart. Make handlers idempotent where that matters.
- **Delays are floors.** `startAfter`, retry delays, and rows inserted from other processes wait for the next poll — up to 60s when idle. `wake()` polls immediately.
- **Statuses:** `P` pending → `R` running → `C` completed / `F` failed. Crash recovery resets `R` → `P` when the topic's worker starts and stops.
- **Timeouts can't abort.** `handlerTimeoutMs` frees the worker slot and schedules a retry; the abandoned handler keeps running, but its result is discarded.

## License

MIT
