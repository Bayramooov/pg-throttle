// Owns awaitable results (run/getResult) via the engine's completed/failed events — the engine stays ignorant of them.
const crypto = require('node:crypto');
const { EventEmitter } = require('node:events');

const createEngine = require('./engine');
const createDeferreds = require('./deferred');
const { insert, peek } = require('./model');
const { withTimeout } = require('./clock');

function toError(summary) {
  const err = new Error(summary?.message ?? 'job failed');
  if (summary?.name) err.name = summary.name;
  return err;
}

function createWorker(db, opts) {
  const { topic = 'DEFAULT', onError = console.error } = opts;

  const emitter = new EventEmitter();
  const deferreds = createDeferreds();

  // A throwing listener must never break the loop — route it to onError.
  const safeEmit = (event, ...args) => {
    try {
      emitter.emit(event, ...args);
    } catch (err) {
      onError(new Error(`pg-throttle: '${event}' listener threw`, { cause: err }));
    }
  };

  const engine = createEngine(db, opts, safeEmit);

  emitter.on('completed', (job, result) => deferreds.resolve(job.id, result));
  emitter.on('failed', (job, err) => deferreds.reject(job.id, err));

  const withTopic = job => ({ ...job, topic: job.topic ?? topic });

  async function addJob(job) {
    const [id] = await insert(db, [withTopic(job)]);
    engine.wake();
    return id;
  }

  async function addBatch(jobs) {
    const batchId = crypto.randomUUID();
    const ids = await insert(
      db,
      jobs.map(j => ({ ...withTopic(j), batchId: j.batchId ?? batchId })),
    );
    engine.wake();
    return { batchId, ids };
  }

  async function run(job, { timeoutMs } = {}) {
    if (!engine.running) throw new Error('pg-throttle: worker stopped'); // check before inserting, else a stopped worker leaves an orphan row
    const [id] = await insert(db, [{ ...withTopic(job), topic }]); // a foreign-topic job would never resolve here
    const promise = deferreds.awaitJob(id);
    // stop() may have run rejectAll during the insert — reject this late arrival rather than hang.
    if (engine.running) engine.wake();
    else deferreds.reject(id, new Error('pg-throttle: worker stopped'));
    return withTimeout(promise, timeoutMs);
  }

  async function getResult(id, { timeoutMs } = {}) {
    id = String(id);
    const promise = deferreds.awaitJob(id); // sign up before reading — no push lost during peek
    try {
      const row = await peek(db, id);
      if (!row) deferreds.reject(id, new Error(`pg-throttle: no job ${id}`));
      else if (row.status === 'C') deferreds.resolve(id, row.result);
      else if (row.status === 'F') deferreds.reject(id, toError(row.result));
      // won't be finished here (stopped, or a foreign topic), so reject rather than hang:
      else if (!engine.running || row.topic !== topic) deferreds.reject(id, new Error(`pg-throttle: no worker running for topic "${row.topic}" in this process`));
    } catch (err) {
      deferreds.reject(id, err); // a peek failure must land in the promise — an orphaned deferred turns rejectAll into an unhandled rejection
    }
    return withTimeout(promise, timeoutMs);
  }

  return {
    start: engine.start,
    wake: engine.wake,
    async stop() {
      await engine.stop();
      deferreds.rejectAll(new Error('pg-throttle: worker stopped'));
    },
    addJob,
    addBatch,
    run,
    getResult,
    on: (event, listener) => {
      emitter.on(event, listener);
    },
    off: (event, listener) => {
      emitter.off(event, listener);
    },
    once: (event, listener) => {
      emitter.once(event, listener);
    },
  };
}

module.exports = createWorker;
