const createLimiter = require('./limiter');
const { createClock, withTimeout } = require('./clock');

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

const IDLE_BASE_MS = 1000;
const MAX_BACKOFF_MS = 60_000; // the poll is only a fallback: adding a job in this process wakes the loop
const MAX_RETRY_DELAY_MS = 300_000;
const MAX_RETRY_AFTER_MS = 365 * 86_400_000; // far more would overflow a Postgres interval
const MAX_RETRY_LIMIT = 32_767; // retry_count is a smallint

// What a failed job keeps in its row. URL credentials are masked before the cut: a cut could leave half a password.
function summarize(err) {
  try {
    return {
      name: String(err?.name ?? 'Error').slice(0, 100),
      message: String(err?.message ?? err)
        .replace(/:\/\/[^\s/]+@/g, '://***@')
        .slice(0, 1000),
    };
  } catch {
    // String() throws on some values, e.g. Object.create(null)
    return { name: 'Error', message: 'pg-throttle: the handler threw a value that cannot be printed' };
  }
}

function createEngine(model, opts, emit) {
  const {
    topic = 'DEFAULT',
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
  // the same rule as the table's CHECK
  if (typeof topic !== 'string' || !/^[A-Z0-9_.:-]{1,64}$/.test(topic)) {
    throw new Error(`pg-throttle: invalid topic "${String(topic)}" (A-Z 0-9 _ . : -, max 64 chars)`);
  }
  checkRate('topicRate', topicRate);
  checkRate('scopeRate', scopeRate);
  checkInt('batchSize', batchSize, 30, 500);
  checkInt('concurrency', concurrency, 1, batchSize);
  checkInt('retryLimit', retryLimit, 0, MAX_RETRY_LIMIT);
  checkInt('retryDelayMs', retryDelayMs, 0);
  checkInt('handlerTimeoutMs', handlerTimeoutMs, 0);

  const limiter = createLimiter({ topicRate, scopeRate });
  // A batch can't use more jobs of one scope than batchSize, and SQL's int stops at 2³¹−1.
  const scopeDepth = limiter.scopeDepth === null ? null : Math.min(limiter.scopeDepth, batchSize);
  const clock = createClock();
  const timeoutMessage = `pg-throttle: handler timed out after ${handlerTimeoutMs}ms`;

  // onError is the last resort: if it throws or rejects, there is nowhere left to say so.
  async function report(err) {
    try {
      await onError(err);
    } catch {}
  }

  function reportLoopError(err) {
    report(new Error(`pg-throttle: loop error (topic=${topic})`, { cause: err }));
  }

  let running = false;
  let loopPromise = null;

  const unstarted = new Set(); // ids of the current batch whose handler has not been called yet

  function nextRetryMs(job, err) {
    if (Number.isFinite(err?.retryAfterMs)) {
      return Math.min(Math.max(err.retryAfterMs, 0), MAX_RETRY_AFTER_MS);
    }
    const doublings = Math.min(job.retryCount, 30); // capped: 0 * 2 ** 1024 is NaN
    return Math.min(retryDelayMs * 2 ** doublings, MAX_RETRY_DELAY_MS);
  }

  async function acquire(job) {
    while (!clock.stopped) {
      const waitMs = limiter.reserve(job);
      if (waitMs === 0) return true;
      await clock.wait(waitMs);
    }
    return false;
  }

  // Every failure ends here: a throwing handler, a timeout, an interrupted job. Each spends a retry.
  async function fail(job, err) {
    if (err?.retry !== false) {
      const delayMs = nextRetryMs(job, err);
      const retried = await model.retry(job.id, retryLimit, delayMs);
      if (retried) {
        emit('retrying', job, err, delayMs);
        return;
      }
    }
    await model.finish(job.id, 'F', summarize(err));
    emit('failed', job, err);
  }

  // A database error in here is thrown to the loop. It must never pass for a failure of the handler.
  async function processJob(job) {
    const admitted = await acquire(job);
    if (!admitted) return; // stopped while waiting: the loop releases the job
    unstarted.delete(job.id);
    emit('active', job);

    let result;
    try {
      // A hung handler can't be aborted: the timeout only frees the slot.
      result = await withTimeout(handler(job), handlerTimeoutMs, timeoutMessage);
    } catch (err) {
      await fail(job, err);
      return;
    }
    if (result === undefined) result = null; // returning nothing is null, for listeners as in the table
    await model.finish(job.id, 'C', result);
    emit('completed', job, result);
  }

  // Claimed jobs that never started go back to pending. The ids are kept until that write succeeds.
  async function release() {
    if (unstarted.size === 0) return;
    await model.release([...unstarted]);
    unstarted.clear();
  }

  async function settleInterrupted() {
    const jobs = await model.running(topic);
    for (const job of jobs) {
      await fail(job, new Error('pg-throttle: interrupted before the job finished'));
    }
  }

  async function runBatch(jobs) {
    for (const job of jobs) unstarted.add(job.id);
    let next = 0;
    let failure;

    // A database error in one slot ends the batch for all of them. The others first finish the job they hold,
    // even one that is still waiting for its rate.
    async function slot() {
      try {
        while (!clock.stopped && !failure && next < jobs.length) {
          const job = jobs[next];
          next += 1;
          await processJob(job);
        }
      } catch (err) {
        if (!failure) failure = err;
      }
    }

    const slots = Math.min(concurrency, jobs.length);
    await Promise.all(Array.from({ length: slots }, () => slot()));
    if (failure) throw failure;
  }

  async function loop() {
    // True when jobs of this topic may be 'R' outside this worker's batch: when the loop starts, and after a
    // database error. Not checked on every pass, or a second worker started by mistake would keep taking this
    // one's batch.
    let interrupted = true;
    let backoffMs = IDLE_BASE_MS;

    function backoff() {
      const ms = backoffMs;
      backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
      return clock.nap(ms);
    }

    emit('started');
    while (!clock.stopped) {
      try {
        await release(); // first, or the check below would take these jobs for interrupted
        if (interrupted) {
          await settleInterrupted();
          interrupted = false;
        }
        const jobs = await model.claim(topic, batchSize, scopeDepth);
        if (jobs.length === 0) {
          await backoff();
          continue;
        }
        backoffMs = IDLE_BASE_MS;
        await runBatch(jobs);
      } catch (err) {
        interrupted = true;
        reportLoopError(err);
        await backoff();
      }
    }
    await release().catch(reportLoopError);
  }

  // Returns nothing: the loop runs in the background, and awaiting it would hang until stop().
  function start() {
    if (running) {
      // a silent return while stop() is still at work would read as a restart
      if (clock.stopped) throw new Error('pg-throttle: await stop() before start()');
      return;
    }
    running = true;
    clock.reset();
    loopPromise = loop().finally(() => {
      running = false;
      emit('stopped');
    });
  }

  async function stop() {
    if (!running) return;
    clock.stop();
    await loopPromise;
  }

  return { topic, start, stop, report, wake: clock.wake };
}

module.exports = createEngine;
