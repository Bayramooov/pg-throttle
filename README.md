# pg-throttle

Durable job queue in your Postgres with multi-level, multi-window rate limiting. No Redis, no broker, zero dependencies.

Built for APIs with layered limits — a Telegram bot, for example, may send 30 messages per second overall but only 1 per second to any single chat. pg-throttle enforces both layers at full speed, each with as many sliding windows as you need, and the queue is a single Postgres table, so jobs survive restarts and crashes.

## Install

```sh
npm install pg-throttle
```

Node.js 22 or newer. CommonJS, works from both `require` and `import`. No runtime dependencies — bring a `pg` `Pool`, or anything with `query(text, params)` returning `{ rows }` that can run queries in parallel (a single `Client` can't). Postgres 9.5 or newer, for `SKIP LOCKED`; CI tests 15 and 19.

Upgrading from 0.1? See [MIGRATION.md](MIGRATION.md).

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

### `setup(db, { schema }?)`

Creates the `throttle_jobs` table and its indexes. `IF NOT EXISTS` — safe to re-run. Pass `schema` (an existing one) to create it there — and pass the same `schema` to `createWorker`. The DDL is sent as one multi-statement query; drivers that only speak the extended protocol (some serverless drivers and poolers) reject that — run the SQL from [Table](#table) yourself there.

### `createWorker(db, options)`

| option             | default         |                                                                       |
| ------------------ | --------------- | --------------------------------------------------------------------- |
| `topic`            | `'DEFAULT'`     | queue name — `A–Z 0–9 _ . : -`, max 64 chars                          |
| `schema`           | —               | schema holding the table (`a–z 0–9 _`); unset, the name resolves through `search_path` |
| `handler`          | required        | `(job) => result`, sync or async; the return value becomes the job's result |
| `topicRate`        | —               | rate for the topic as a whole                                          |
| `scopeRate`        | —               | rate applied per distinct `scope` value                                |
| `batchSize`        | `200`           | jobs claimed per poll (30–500)                                         |
| `concurrency`      | `10`            | parallel handlers (1–batchSize)                                        |
| `retryLimit`       | `3`             | retries after the first attempt (0–32767)                              |
| `retryDelayMs`     | `5000`          | retry backoff base — doubles per retry, capped at 5 min                |
| `handlerTimeoutMs` | `600000`        | frees the slot when a handler hangs; `0` disables                      |
| `onError`          | `console.error` | receives operational errors (DB hiccups, throwing listeners); whatever it throws or rejects with is ignored |

Invalid options throw at `createWorker`.

A rate is `{ max, windowMs }` or an array of them — a job runs only when every window has room:

```js
topicRate: [{ max: 30, windowMs: 1000 }, { max: 1000, windowMs: 60_000 }]
```

Set `schema` if other database roles can create tables in a schema on your `search_path`: one of them could put its own `throttle_jobs` in front of yours.

Jobs without a `scope` skip `scopeRate`. With a `scopeRate`, one poll takes at most the smallest `max` of jobs from one scope, so one busy scope can't fill a batch.

### Choosing rates

Use the limits the API documents, and keep the windows short.

- `topicRate` limits the whole worker: the whole bot, the whole API key. `scopeRate` limits each `scope` on its own: one chat, one customer.
- **Use windows of seconds.** `{ max: 30, windowMs: 1000 }`, not `{ max: 1800, windowMs: 60_000 }`: the second one sends all 1,800 at once, then nothing for the rest of the minute.
- **Set `concurrency` high enough to reach the rate:** rate per second × handler duration in seconds. 30 calls a second at 300 ms each need 9.
- **Avoid long windows**, most of all in `scopeRate`. A job whose window is full holds its handler slot until the window opens, and the jobs behind it wait too. With `{ max: 5, windowMs: 3_600_000 }`, a few busy scopes can hold every slot, and the whole topic, for an hour ([#3](https://github.com/Bayramooov/pg-throttle/issues/3)).
- **For a long limit**, set `startAfter` on the jobs so that none is due before it may run, or give that work its own topic.

### Worker

- `start()` / `stop()` — `stop()` waits for in-flight handlers, then releases claimed jobs that have not started back to pending. Await `stop()` before you call `start()` again.
- `addJob({ scope?, data?, priority?, startAfter?, batchId? })` → `id`. Higher `priority` runs first, FIFO within equal priority; `startAfter` delays the job. `scope` has the same charset as `topic`; `batchId` is any UUID. A worker adds jobs to its own topic only.
- `addBatch(jobs)` → `{ batchId, ids }` — one insert for many jobs, sharing a generated `batchId` (a job's own `batchId` wins). At most 10,000 jobs per call: split larger sets, and pass the same `batchId` to every part.
- `wake()` — trigger an immediate poll, e.g. after inserting rows from another process.
- `on` / `off` / `once` — events: `started`, `active(job)`, `completed(job, result)`, `retrying(job, err, delayMs)`, `failed(job, err)`, `stopped`.

The `job` your handler and listeners receive is the full row, camel-cased: `{ id, topic, scope, data, priority, status, retryCount, startAfter, result, batchId, createdAt, startedAt, completedAt }`.

### Failures and retries

A throwing handler is retried with exponential delay until `retryLimit` is exhausted, then the job is marked failed. Two properties on the thrown error adjust this:

```js
err.retry = false;       // don't retry — fail now (bad input, permanent errors)
err.retryAfterMs = 5000; // schedule the next attempt yourself (e.g. from a 429 Retry-After header); a finite number, clamped to 0 – 1 year
```

A job is **interrupted** when its worker dies, or when a database error loses its outcome. The topic's worker then counts one failed attempt, with the error `pg-throttle: interrupted before the job finished`: the job is retried after the usual delay, or failed once `retryLimit` is spent. A worker claims a whole batch, so a crash interrupts up to `batchSize` jobs, most of them not started. With `retryLimit: 0` those fail without having run.

The handler's result, or a failed job's error (`name`, `message`), is stored as JSON in the row. To read it later: `SELECT status, result FROM throttle_jobs WHERE id = $1`. What JSON or Postgres can't hold is stored degraded: a BigInt as a string, a NUL character or half an emoji as `U+FFFD`, a value with a cycle as the text `"[Unserializable]"`. Listeners still get the original value.

A stored error message is cut to 1,000 characters (the name to 100), and passwords in `scheme://user:pass@host` URLs are masked. Nothing else is treated as a secret: if an error can carry a token, throw a cleaned one.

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

- **One worker per topic, globally.** Rate limits are enforced in-process, and a starting worker treats every claimed job of its topic as interrupted. Many workers are fine — one per topic, in any process.
- **Limits reset on restart.** Sliding windows live in process memory — after a crash-restart, the first window can briefly exceed the limit.
- **At-least-once, bounded.** If the process dies mid-handler, or a result can't be written (the write is tried twice), the job runs again as a retry, so `retryLimit` bounds it. Make handlers idempotent where that matters.
- **Delays are floors.** `startAfter`, retry delays, and rows inserted from other processes wait for the next poll — up to 60s when idle. `wake()` ends an idle wait at once.
- **A batch is worked through in order.** The worker claims up to `batchSize` jobs per poll and finishes them before it polls again. A more urgent job added meanwhile waits for that batch — see [Choosing rates](#choosing-rates).
- **Statuses:** `P` pending → `R` claimed → `C` completed / `F` failed. `R` covers the running jobs and the rest of their batch; `started_at` is the claim time.
- **Timeouts can't abort.** `handlerTimeoutMs` frees the worker slot and schedules a retry; the abandoned handler keeps running, but its result is discarded.

## Development

```sh
DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres npm test
```

The tests run against a real Postgres, in schemas of their own (`throttle_test*`), and fail below 100% coverage. Security reports: see [SECURITY.md](SECURITY.md).

## License

MIT
