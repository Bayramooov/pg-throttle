# Migrating from 0.1 to 0.2

The table is the same. There is no database migration.

Stop the 0.1 workers with `await worker.stop()` before the 0.2 ones start. A job that a killed 0.1 worker left `R` loses one retry in 0.2.

## What breaks

- **Node.js 22 or newer is required.**
- **`run()` and `getResult()` are removed.** Listen to the `completed` and `failed` events, or read the job's row: `SELECT status, result FROM throttle_jobs WHERE id = $1`.
- **A worker adds jobs to its own topic only.** `addJob({ topic: 'OTHER' })` throws. Call `addJob` on the worker of that topic.
- **A job interrupted by a crash spends a retry.** In 0.1 it ran again for free, any number of times. This covers every job the dead worker had claimed, started or not. With `retryLimit: 0` such a job fails instead of running again.
- **`addBatch` takes at most 10,000 jobs.** Split larger sets, and pass the same `batchId` to every part.
- **`retryLimit` above 32,767 throws.** So does a `topic` that is not a string.
- **Stored error messages are cut to 1,000 characters**, and passwords in URLs are replaced by `***`. Listeners still get the original error.
- **A result with a cycle is stored as `"[Unserializable]"`.** 0.1 stored a partial copy with `"[Circular]"` marks.
- **Database errors reach `onError` under one message:** `pg-throttle: loop error (topic=…)`, with the driver's error as `cause`. The `finalize failed` and `loop crashed` messages are gone.

## New

- **`schema`**: `setup(db, { schema: 'jobs' })` and `createWorker(db, { schema: 'jobs', … })` pin the table to one schema. For an existing table, pass the schema it already lives in (usually `public`).
