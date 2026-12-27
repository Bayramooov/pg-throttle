const crypto = require('node:crypto');
const { EventEmitter } = require('node:events');

const createEngine = require('./engine');
const { createModel } = require('./model');

function createWorker(db, opts = {}) {
  const model = createModel(db, opts.schema);

  // captureRejections turns the rejection of an async listener into an 'error' event. Unhandled, it ends the process.
  const emitter = new EventEmitter({ captureRejections: true });

  function emit(event, ...args) {
    try {
      emitter.emit(event, ...args);
    } catch (err) {
      engine.report(new Error(`pg-throttle: '${event}' listener threw`, { cause: err }));
    }
  }

  const engine = createEngine(model, opts, emit);
  const { topic } = engine;
  emitter.on('error', err => engine.report(new Error('pg-throttle: async listener rejected', { cause: err })));

  function own(job) {
    if (job.topic != null && job.topic !== topic) {
      throw new Error(`pg-throttle: a worker adds jobs to its own topic only ("${topic}")`);
    }
    return { ...job, topic };
  }

  async function addJob(job) {
    const [id] = await model.insert([own(job)]);
    engine.wake();
    return id;
  }

  async function addBatch(jobs) {
    const batchId = crypto.randomUUID();
    const ids = await model.insert(jobs.map(job => ({ ...own(job), batchId: job.batchId ?? batchId })));
    engine.wake();
    return { batchId, ids };
  }

  return {
    start: engine.start,
    stop: engine.stop,
    wake: engine.wake,
    addJob,
    addBatch,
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
