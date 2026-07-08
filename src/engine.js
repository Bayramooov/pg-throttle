// The engine knows nothing about awaitable results — that boundary lives in the wrapper.
const createLimiter = require('./limiter');
const { createClock, withTimeout } = require('./clock');
const { toJob, claim, complete, fail, retry, recover } = require('./model');

function checkInt(name, value, min, max = Infinity) {
  if (Number.isInteger(value) && value >= min && value <= max) return;
  const range = max === Infinity ? `>= ${min}` : `${min}-${max}`;
  throw new Error(`pg-throttle: ${name} must be an integer ${range}`);
}

function checkRate(name, rate) {
  if (rate == null) return;
  const windows = Array.isArray(rate) ? rate : [rate];
  for (const w of windows) {
    checkInt(`${name}.max`, w?.max, 1);
    checkInt(`${name}.windowMs`, w?.windowMs, 1);
  }
}

const IDLE_BASE_MS = 500;
const MAX_BACKOFF_MS = 60_000; // a long ceiling is fine: same-process enqueues wake the loop, the poll is just a fallback
const MAX_RETRY_DELAY_MS = 300_000;

function createEngine(db, opts, emit) {
  const {
    topic = 'DEFAULT', //
    handler,
    topicRate,
    scopeRate,
    batchSize = 200,
    concurrency = 10,
    retryLimit = 3,
    retryDelayMs = 5000,
    handlerTimeoutMs = 600_000,
    onError = console.error,
  } = opts;

  if (typeof handler !== 'function') throw new Error('pg-throttle: handler is required');
  if (typeof onError !== 'function') throw new Error('pg-throttle: onError must be a function');
  // mirrors the DDL CHECK — an invalid topic would poll forever and fail inserts with a bare constraint error
  if (!/^[A-Z0-9_.:-]{1,64}$/.test(topic)) throw new Error(`pg-throttle: invalid topic "${topic}" (A-Z 0-9 _ . : -, max 64 chars)`);
  checkRate('topicRate', topicRate);
  checkRate('scopeRate', scopeRate);
  checkInt('batchSize', batchSize, 30, 500);
  checkInt('concurrency', concurrency, 1, batchSize);
  checkInt('retryLimit', retryLimit, 0);
  checkInt('retryDelayMs', retryDelayMs, 0);
  checkInt('handlerTimeoutMs', handlerTimeoutMs, 0);

  const limiter = createLimiter({ topicRate, scopeRate });
  const clock = createClock();

  let running = false;
  let loopPromise = null;
  let backoffMs = IDLE_BASE_MS;

  function backoff() {
    backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
    return clock.nap(backoffMs);
  }

  function nextRetryMs(job, err) {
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
    if (!(await acquire(job))) return; // stopped mid-wait: leave the row 'R' for the loop's final recover()
    emit('active', job);
    let result, handlerErr;
    let ok = false;
    try {
      // Can't abort a hung handler — the timeout only frees the slot; withTimeout swallows the zombie's later rejection.
      // ?? null: observers must see the same value complete() stores.
      result = (await withTimeout(handler(job), handlerTimeoutMs, `pg-throttle: handler timed out after ${handlerTimeoutMs}ms`)) ?? null;
      ok = true;
    } catch (err) {
      handlerErr = err;
    }
    try {
      if (ok) {
        await complete(db, row.id, result);
        emit('completed', job, result);
        return;
      }
      const canRetry = handlerErr?.retry !== false && retryLimit > 0;
      const delayMs = nextRetryMs(job, handlerErr);
      const requeued = canRetry && (await retry(db, row.id, retryLimit, delayMs));
      if (requeued) {
        emit('retrying', job, handlerErr, delayMs);
        return;
      }
      await fail(db, row.id, { name: handlerErr?.name ?? 'Error', message: String(handlerErr?.message ?? handlerErr) });
      emit('failed', job, handlerErr);
    } catch (dbErr) {
      // A finalize DB blip must not fake a handler outcome — leave the row 'R'; recover() re-runs it.
      onError(new Error(`pg-throttle: finalize failed (topic=${topic}, id=${row.id})`, { cause: dbErr }));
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
        backoffMs = IDLE_BASE_MS;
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
    if (running) {
      // a silent return mid-stop would read as a restart
      if (clock.stopped) throw new Error('pg-throttle: await stop() before start()');
      return;
    }
    running = true;
    clock.reset();
    backoffMs = IDLE_BASE_MS; // so a restart polls promptly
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
