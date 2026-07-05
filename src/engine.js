// The engine knows nothing about awaitable results — that boundary lives in the wrapper.
const createLimiter = require('./limiter');
const { createClock, withTimeout } = require('./clock');
const { toJob, claim, complete, fail, retry, recover } = require('./model');

const clamp = (n, lo, hi) => Math.min(hi, Math.max(lo, n));

const IDLE_BASE_MS = 1000;
const MAX_BACKOFF_MS = 60_000; // a long ceiling is fine: same-process enqueues wake the loop, the poll is just a fallback
const MAX_RETRY_DELAY_MS = 300_000;

function createEngine(db, opts, emit) {
  const {
    topic = 'DEFAULT',
    handler,
    topicRate,
    scopeRate,
    retryLimit = 3,
    retryDelayMs = 5000,
    handlerTimeoutMs = 600_000,
    onError = console.error,
  } = opts;

  if (typeof handler !== 'function') throw new Error('pg-throttle: handler is required');

  const batchSize = clamp(opts.batchSize ?? 200, 30, 500);
  const concurrency = clamp(opts.concurrency ?? 10, 1, batchSize);

  const limiter = createLimiter({ topicRate, scopeRate });
  const clock = createClock();

  let running = false;
  let loopPromise = null;
  let delay = IDLE_BASE_MS;

  function backoff() {
    delay = Math.min(delay * 2, MAX_BACKOFF_MS);
    return clock.nap(delay);
  }

  function retryDelay(job, err) {
    if (Number.isFinite(err?.retryAfterMs)) return err.retryAfterMs;
    return Math.min(retryDelayMs * 2 ** job.retryCount, MAX_RETRY_DELAY_MS);
  }

  async function acquire(job) {
    for (;;) {
      if (clock.stopped) return false;
      const waitMs = limiter.reserve(job);
      if (waitMs === 0) return true;
      await clock.wait(waitMs);
    }
  }

  async function processRow(row) {
    const job = toJob(row);
    if (!(await acquire(job))) return; // stopped mid-wait: leave the row 'R', recovered next start()
    emit('active', job);
    try {
      // Can't abort a hung handler — the timeout only frees the slot; withTimeout swallows the zombie's later rejection.
      // ?? null: observers must see the same value complete() stores.
      const result = (await withTimeout(handler(job), handlerTimeoutMs, `pg-throttle: handler timed out after ${handlerTimeoutMs}ms`)) ?? null;
      await complete(db, row.id, result);
      emit('completed', job, result);
    } catch (err) {
      try {
        const canRetry = err?.retry !== false && retryLimit > 0;
        const delayMs = retryDelay(job, err);
        const requeued = canRetry && (await retry(db, row.id, retryLimit, delayMs));
        if (requeued) {
          emit('retrying', job, err, delayMs);
          return;
        }
        await fail(db, row.id, { name: err?.name ?? 'Error', message: String(err?.message ?? err) });
        emit('failed', job, err);
      } catch (dbErr) {
        onError(new Error(`pg-throttle: finalize failed (topic=${topic}, id=${row.id})`, { cause: dbErr }));
      }
    }
  }

  async function loop() {
    await recover(db, topic);
    emit('started');
    while (!clock.stopped) {
      try {
        const rows = await claim(db, { topic, batchSize, scopeDepth: limiter.scopeDepth });
        if (!rows.length) {
          await backoff();
          continue;
        }
        delay = IDLE_BASE_MS;
        let idx = 0;
        const tasks = Array.from({ length: Math.min(concurrency, rows.length) }, async () => {
          while (!clock.stopped && idx < rows.length) await processRow(rows[idx++]);
        });
        await Promise.all(tasks);
      } catch (err) {
        onError(new Error(`pg-throttle: loop error (topic=${topic})`, { cause: err }));
        await backoff();
      }
    }
    await recover(db, topic);
  }

  // Returns nothing — the loop runs in the background; awaiting it would hang until stop().
  function start() {
    if (running) return;
    running = true;
    clock.reset();
    delay = IDLE_BASE_MS; // reset backoff so a restart polls promptly
    loopPromise = loop()
      .catch(err => onError(new Error('pg-throttle: loop crashed', { cause: err })))
      .finally(() => {
        running = false;
        emit('stopped');
      });
  }

  async function stop() {
    if (!running) return;
    clock.stop();
    await loopPromise;
  }

  return {
    start,
    stop,
    wake: clock.wake,
    get running() {
      return running;
    },
  };
}

module.exports = createEngine;
