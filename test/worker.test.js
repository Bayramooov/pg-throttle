// The whole library against a real Postgres. Set DATABASE_URL, or run one at localhost:5432 (postgres/postgres).
// Everything lives in schemas created here, and each test works on a topic of its own.
const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { Pool } = require('pg');

const { createWorker, setup } = require('..');

const URL = process.env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/postgres';
const SCHEMA = 'throttle_test';
const TABLE = `${SCHEMA}.throttle_jobs`;
const db = new Pool({ connectionString: URL });

before(async () => {
  await db.query(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE; CREATE SCHEMA ${SCHEMA}`);
  await setup(db, { schema: SCHEMA });
  // Every id in this file is past what a JS number holds exactly, so an id handled as a number shows up as a failure.
  await db.query(`ALTER SEQUENCE ${TABLE}_id_seq RESTART WITH 9007199254740993`);
});
after(() => db.end());

// ---------------------------------------------------------------- helpers

let topics = 0;
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const fetchRow = async id => (await db.query(`SELECT * FROM ${TABLE} WHERE id = $1`, [id])).rows[0];
const messages = errors => errors.map(e => `${e.message} <- ${e.cause?.message}`);

async function until(check, what = 'condition') {
  for (const deadline = Date.now() + 5000; Date.now() < deadline; await sleep(5)) if (await check()) return;
  assert.fail(`timed out waiting for ${what}`);
}

// Waits for a job to finish and returns its row.
async function finished(id) {
  let row;
  await until(async () => {
    row = await fetchRow(id);
    return row.status === 'C' || row.status === 'F';
  }, `job ${id} to finish`);
  return row;
}

// The stored result of a job, once it is done. Rejects if the job failed.
async function resultOf(id) {
  const row = await finished(id);
  if (row.status === 'F') throw new Error(row.result.message);
  return row.result;
}

// Adds a job and waits for its result.
const run = async (worker, job = {}) => resultOf(await worker.addJob(job));

// A worker on a fresh topic that is stopped when its test ends; onError is collected, never printed.
// The short handlerTimeoutMs is for failed tests: a handler left stuck would otherwise keep stop(), and the whole
// run, waiting for the default ten minutes.
function make(t, opts = {}, database = db) {
  const errors = [];
  const topic = `T${++topics}`;
  const worker = createWorker(database, { schema: SCHEMA, topic, retryDelayMs: 0, handlerTimeoutMs: 3000, onError: err => errors.push(err), handler: () => null, ...opts });
  t.after(() => worker.stop());
  return { worker, errors, topic };
}

function record(worker) {
  const events = [];
  for (const name of ['started', 'active', 'completed', 'retrying', 'failed', 'stopped']) worker.on(name, (job, ...rest) => events.push([name, job?.id, ...rest]));
  return events;
}

const next = (worker, event) => new Promise(resolve => worker.once(event, (...args) => resolve(args)));

// The same database, except that queries matching `pattern` fail while `times` lasts.
function flaky(pattern, times = 1) {
  const state = { left: times, hits: 0 };
  const query = (text, params) => {
    if (pattern.test(text) && state.left > 0) {
      state.left--;
      state.hits++;
      return Promise.reject(new Error('db down'));
    }
    return db.query(text, params);
  };
  return { query, state };
}

const SQL = {
  insert: /^INSERT INTO/,
  claim: /^WITH picked/,
  release: /SET status = 'P', started_at = NULL WHERE id = ANY/,
  finish: /SET status = \$2/,
  retry: /retry_count = retry_count \+ 1/,
  running: /^SELECT \* FROM/,
};

// ---------------------------------------------------------------- setup

test('setup: creates the table and its indexes, and is safe to re-run', async () => {
  await setup(db, { schema: SCHEMA });
  const { rows } = await db.query(`SELECT indexname FROM pg_indexes WHERE schemaname = $1 ORDER BY 1`, [SCHEMA]);
  assert.deepEqual(
    rows.map(r => r.indexname),
    ['throttle_jobs_claim_idx', 'throttle_jobs_pkey', 'throttle_jobs_recover_idx', 'throttle_jobs_scope_idx'],
  );
});

test('setup: without a schema the table lands wherever search_path points, and a worker finds it there', async t => {
  await db.query(`DROP SCHEMA IF EXISTS ${SCHEMA}_default CASCADE; CREATE SCHEMA ${SCHEMA}_default`);
  const pool = new Pool({ connectionString: URL, options: `-c search_path=${SCHEMA}_default` });
  t.after(() => pool.end());
  await setup(pool);
  const worker = createWorker(pool, { handler: job => job.topic });
  t.after(() => worker.stop());
  const completed = next(worker, 'completed');
  worker.start();
  await worker.addJob({});
  assert.equal((await completed)[1], 'DEFAULT');
  assert.equal((await db.query(`SELECT count(*)::int AS n FROM ${SCHEMA}_default.throttle_jobs`)).rows[0].n, 1);
});

test('schema: only a plain lowercase identifier ever reaches the SQL', async () => {
  for (const schema of ['public"; DROP TABLE x; --', 'Public', 'a.b', 'a b', '', 'x'.repeat(64), 'ok\n', 5, {}, ['public'], Symbol('s')]) {
    await assert.rejects(setup(db, { schema }), /invalid schema/);
    assert.throws(() => createWorker(db, { schema, handler() {} }), /invalid schema/);
  }
  for (const schema of ['x'.repeat(63), '1abc', '_']) assert.doesNotThrow(() => createWorker(db, { schema, handler() {} }));
});

test('schema: a pinned worker ignores a table that shadows it on search_path', async t => {
  await db.query(`DROP SCHEMA IF EXISTS ${SCHEMA}_evil CASCADE; CREATE SCHEMA ${SCHEMA}_evil; CREATE TABLE ${SCHEMA}_evil.throttle_jobs (LIKE ${TABLE} INCLUDING ALL)`);
  const pool = new Pool({ connectionString: URL, options: `-c search_path=${SCHEMA}_evil,${SCHEMA}` });
  t.after(() => pool.end());
  const unpinned = createWorker(pool, { topic: 'SHADOW', handler() {} });
  const pinned = createWorker(pool, { topic: 'SHADOW', schema: SCHEMA, handler() {} });
  await unpinned.addJob({});
  await pinned.addJob({});
  const count = async table => (await db.query(`SELECT count(*)::int AS n FROM ${table} WHERE topic = 'SHADOW'`)).rows[0].n;
  assert.equal(await count(`${SCHEMA}_evil.throttle_jobs`), 1); // the unqualified name was hijacked
  assert.equal(await count(TABLE), 1); // the pinned one was not
});

// ---------------------------------------------------------------- options

test('options: invalid ones throw at createWorker', () => {
  const bad = (opts, message) => assert.throws(() => createWorker(db, { handler() {}, ...opts }), { message });
  assert.throws(() => createWorker(db), { message: 'pg-throttle: handler is required' }); // no options at all
  bad({ handler: undefined }, 'pg-throttle: handler is required');
  bad({ handler: 'nope' }, 'pg-throttle: handler is required');
  bad({ onError: 'nope' }, 'pg-throttle: onError must be a function');
  for (const topic of ['lower', 'SPA CE', '', 'X'.repeat(65), 'A\n', 5, ['A'], { toString: () => 'A' }, Symbol('A'), null]) bad({ topic }, /invalid topic/);
  bad({ topicRate: { max: 0, windowMs: 1000 } }, 'pg-throttle: topicRate.max must be an integer >= 1');
  bad({ topicRate: { max: 1 } }, 'pg-throttle: topicRate.windowMs must be an integer >= 1');
  bad({ topicRate: { max: 1, windowMs: 0 } }, 'pg-throttle: topicRate.windowMs must be an integer >= 1');
  bad({ scopeRate: [{ max: 1, windowMs: 1000 }, null] }, 'pg-throttle: scopeRate.max must be an integer >= 1');
  bad({ scopeRate: { max: 1.5, windowMs: 1000 } }, 'pg-throttle: scopeRate.max must be an integer >= 1');
  bad({ batchSize: 29 }, 'pg-throttle: batchSize must be an integer 30-500');
  bad({ batchSize: 501 }, 'pg-throttle: batchSize must be an integer 30-500');
  bad({ batchSize: 100.5 }, 'pg-throttle: batchSize must be an integer 30-500');
  bad({ concurrency: 0 }, 'pg-throttle: concurrency must be an integer 1-200');
  bad({ concurrency: 31, batchSize: 30 }, 'pg-throttle: concurrency must be an integer 1-30');
  bad({ retryLimit: -1 }, 'pg-throttle: retryLimit must be an integer 0-32767');
  bad({ retryLimit: 32_768 }, 'pg-throttle: retryLimit must be an integer 0-32767');
  bad({ retryDelayMs: -1 }, 'pg-throttle: retryDelayMs must be an integer >= 0');
  bad({ retryDelayMs: Infinity }, 'pg-throttle: retryDelayMs must be an integer >= 0');
  bad({ handlerTimeoutMs: -1 }, 'pg-throttle: handlerTimeoutMs must be an integer >= 0');
  bad({ handlerTimeoutMs: '1000' }, 'pg-throttle: handlerTimeoutMs must be an integer >= 0');
});

test('options: the limits themselves are accepted', () => {
  const ok = opts => assert.doesNotThrow(() => createWorker(db, { handler() {}, ...opts }));
  ok({ topic: 'A-Z_0.9:' + 'X'.repeat(56) });
  ok({ batchSize: 30, concurrency: 30 });
  ok({ batchSize: 500, concurrency: 500 });
  ok({ retryLimit: 0, retryDelayMs: 0, handlerTimeoutMs: 0 });
  ok({ retryLimit: 32_767 });
  ok({ topicRate: [{ max: 1, windowMs: 1 }], scopeRate: { max: 1, windowMs: 1 } });
});

test('defaults: the topic, three retries after a five-second first delay, ten handlers at once', async t => {
  const gate = Promise.withResolvers();
  let active = 0;
  const worker = createWorker(db, {
    schema: SCHEMA,
    onError() {},
    handler: async job => {
      if (job.data.fail) {
        const err = new Error('no');
        if (job.retryCount > 0) err.retryAfterMs = 0; // only the first delay is left to the default
        throw err;
      }
      active++;
      await gate.promise;
    },
  });
  t.after(async () => {
    gate.resolve();
    await worker.stop();
    await db.query(`DELETE FROM ${TABLE} WHERE topic = 'DEFAULT'`);
  });
  worker.start();

  const retrying = next(worker, 'retrying');
  const failing = await worker.addJob({ data: { fail: true } });
  const [job, , delayMs] = await retrying;
  assert.equal(job.topic, 'DEFAULT');
  assert.equal(delayMs, 5000);
  await db.query(`UPDATE ${TABLE} SET start_after = now() WHERE id = $1`, [failing]); // instead of waiting five seconds
  worker.wake();
  assert.equal((await finished(failing)).retry_count, 3);

  await worker.addBatch(Array.from({ length: 12 }, () => ({})));
  await until(() => active === 10, 'ten handlers running');
  await sleep(50);
  assert.equal(active, 10); // two more are waiting, and no eleventh has started
});

// ---------------------------------------------------------------- enqueueing

test('addJob: stores the job with its defaults and returns the id as a string', async t => {
  const { worker, topic } = make(t);
  const id = await worker.addJob({});
  assert.match(id, /^\d+$/);
  const row = await fetchRow(id);
  assert.deepEqual(
    { topic: row.topic, scope: row.scope, data: row.data, priority: row.priority, status: row.status, retry_count: row.retry_count, start_after: row.start_after, result: row.result, batch_id: row.batch_id, started_at: row.started_at, completed_at: row.completed_at },
    { topic, scope: null, data: {}, priority: 0, status: 'P', retry_count: 0, start_after: null, result: null, batch_id: null, started_at: null, completed_at: null },
  );
  assert.ok(row.created_at instanceof Date);
});

test('addJob: stores every field it is given', async t => {
  const { worker, topic } = make(t);
  const startAfter = new Date(Date.now() + 3_600_000);
  const batchId = '5a0c7f0e-6c9c-4a6e-9d62-0d1b6c1f0b11';
  const id = await worker.addJob({ topic, scope: '-100:42', data: { text: 'hi', n: [1, 2] }, priority: 7, startAfter, batchId });
  const row = await fetchRow(id);
  assert.deepEqual(
    { topic: row.topic, scope: row.scope, data: row.data, priority: row.priority, start_after: row.start_after, batch_id: row.batch_id },
    { topic, scope: '-100:42', data: { text: 'hi', n: [1, 2] }, priority: 7, start_after: startAfter, batch_id: batchId },
  );
});

test('addJob and addBatch: a job for another topic is refused', async t => {
  const { worker, topic } = make(t);
  const other = `${topic}.OTHER`;
  const message = `pg-throttle: a worker adds jobs to its own topic only ("${topic}")`;
  await assert.rejects(worker.addJob({ topic: other }), { message });
  await assert.rejects(worker.addBatch([{}, { topic: other }]), { message });
  const { rows } = await db.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE topic = ANY($1)`, [[topic, other]]);
  assert.equal(rows[0].n, 0); // not even the batch's first job
});

test('addJob: the table itself rejects a bad scope', async t => {
  const { worker } = make(t);
  await assert.rejects(worker.addJob({ scope: 'has space' }), /throttle_jobs_scope_chk/);
});

test('addBatch: one insert, one shared batchId — unless a job brings its own', async t => {
  const { worker, topic } = make(t);
  const own = '11111111-2222-4333-8444-555555555555';
  const { batchId, ids } = await worker.addBatch([{ data: { n: 1 } }, { data: { n: 2 }, batchId: own }, { scope: 'A' }]);
  assert.match(batchId, /^[0-9a-f-]{36}$/);
  assert.equal(ids.length, 3);
  const { rows } = await db.query(`SELECT id, batch_id, data, scope FROM ${TABLE} WHERE topic = $1 ORDER BY id`, [topic]);
  assert.deepEqual(rows.map(r => r.id), ids); // ids come back in input order
  assert.deepEqual(rows.map(r => r.batch_id), [batchId, own, batchId]);
  assert.deepEqual(rows.map(r => r.data), [{ n: 1 }, { n: 2 }, {}]);
});

test('addBatch: an empty batch inserts nothing, and one past the size limit is refused up front', async t => {
  const { worker, topic } = make(t);
  assert.deepEqual((await worker.addBatch([])).ids, []);
  await assert.rejects(worker.addBatch(Array.from({ length: 10_001 }, () => ({}))), { message: 'pg-throttle: a batch holds at most 10000 jobs' });
  assert.equal((await db.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE topic = $1`, [topic])).rows[0].n, 0);
});

test('addBatch: the size limit itself fits in one statement', async t => {
  const { worker, topic } = make(t);
  const { ids } = await worker.addBatch(Array.from({ length: 10_000 }, (_, n) => ({ data: { n } })));
  assert.equal(ids.length, 10_000);
  await db.query(`DELETE FROM ${TABLE} WHERE topic = $1`, [topic]);
});

// ---------------------------------------------------------------- processing

test('a job runs: the handler gets the row, the result is stored, the events fire in order', async t => {
  let seen;
  const { worker, topic, errors } = make(t, { handler: job => ((seen = job), { sent: job.data.text }) });
  const events = record(worker);
  worker.start();
  const id = await worker.addJob({ scope: 'CHAT', data: { text: 'hello' }, priority: 3 });
  assert.deepEqual(await resultOf(id), { sent: 'hello' });

  assert.deepEqual(
    { id: seen.id, topic: seen.topic, scope: seen.scope, data: seen.data, priority: seen.priority, status: seen.status, retryCount: seen.retryCount, startAfter: seen.startAfter, result: seen.result, batchId: seen.batchId, completedAt: seen.completedAt },
    { id, topic, scope: 'CHAT', data: { text: 'hello' }, priority: 3, status: 'R', retryCount: 0, startAfter: null, result: null, batchId: null, completedAt: null },
  );
  assert.ok(seen.createdAt instanceof Date && seen.startedAt instanceof Date);

  const row = await fetchRow(id);
  assert.equal(row.status, 'C');
  assert.deepEqual(row.result, { sent: 'hello' });
  assert.ok(row.completed_at >= row.started_at);
  await until(() => events.length === 3);
  assert.deepEqual(events, [['started', undefined], ['active', id], ['completed', id, { sent: 'hello' }]]);
  assert.deepEqual(errors, []);
});

test('a handler may be sync or async, and returning nothing gives null, to listeners and in the table', async t => {
  const { worker } = make(t, { handler: job => (job.data.async ? Promise.resolve(undefined) : undefined) });
  const results = [];
  worker.on('completed', (job, result) => results.push(result));
  worker.start();
  assert.equal(await run(worker, { data: { async: true } }), null);
  assert.equal(await run(worker), null);
  await until(() => results.length === 2);
  assert.deepEqual(results, [null, null]);
});

test('order: higher priority first, then first in first out', async t => {
  const order = [];
  const { worker } = make(t, { concurrency: 1, handler: job => order.push(job.data.name) });
  await worker.addBatch([{ data: { name: 'first' } }, { data: { name: 'second' } }, { data: { name: 'urgent' }, priority: 5 }, { data: { name: 'low' }, priority: -5 }]);
  const last = await worker.addJob({ data: { name: 'third' } });
  worker.start();
  await resultOf(last);
  await until(() => order.length === 5);
  assert.deepEqual(order, ['urgent', 'first', 'second', 'third', 'low']);
});

test('startAfter: a delayed job waits for its time', async t => {
  const { worker } = make(t, { handler: () => Date.now() });
  const startAfter = new Date(Date.now() + 600);
  const id = await worker.addJob({ startAfter });
  worker.start();
  await sleep(100);
  worker.wake(); // polls, and must leave it alone
  await sleep(50);
  assert.equal((await fetchRow(id)).status, 'P');
  await sleep(500);
  worker.wake();
  assert.ok((await resultOf(id)) >= startAfter.getTime());
});

test("status: a claimed batch is 'R' until each of its jobs is done", async t => {
  const gate = Promise.withResolvers();
  const { worker, topic } = make(t, { concurrency: 2, handler: () => gate.promise });
  const { ids } = await worker.addBatch(Array.from({ length: 6 }, () => ({})));
  worker.start();
  const statuses = async () => (await db.query(`SELECT status FROM ${TABLE} WHERE topic = $1 ORDER BY id`, [topic])).rows.map(r => r.status).join('');
  await until(async () => (await statuses()) === 'RRRRRR', 'the whole batch claimed'); // two running, four lined up behind them
  gate.resolve('ok');
  await until(async () => (await statuses()) === 'CCCCCC');
});

test('concurrency: never more handlers at once than allowed', async t => {
  const gate = Promise.withResolvers();
  let active = 0;
  let peak = 0;
  const { worker } = make(t, {
    concurrency: 3,
    handler: async () => {
      peak = Math.max(peak, ++active);
      await gate.promise;
      await sleep(5);
      active--;
    },
  });
  const { ids } = await worker.addBatch(Array.from({ length: 12 }, () => ({})));
  worker.start();
  await until(() => active === 3, 'three handlers running');
  await sleep(50);
  assert.equal(active, 3); // nine more are waiting, and no fourth has started
  gate.resolve();
  await Promise.all(ids.map(id => resultOf(id)));
  assert.equal(peak, 3);
});

test('batches: a backlog larger than one batch drains completely', async t => {
  let ran = 0;
  const { worker, topic } = make(t, { batchSize: 30, concurrency: 30, handler: () => ++ran });
  await worker.addBatch(Array.from({ length: 95 }, () => ({})));
  const began = performance.now();
  worker.start();
  await until(() => ran === 95);
  assert.ok(performance.now() - began < 1000, 'a worker with work to do polls again at once, without a nap between batches');
  await until(async () => (await db.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE topic = $1 AND status = 'C'`, [topic])).rows[0].n === 95);
});

test('addJob and addBatch wake a napping worker instead of leaving the job to the next poll', async t => {
  const { worker } = make(t, { handler: () => performance.now() });
  worker.start();
  for (const enqueue of [() => worker.addJob({}), async () => (await worker.addBatch([{}])).ids[0]]) {
    await sleep(100); // nothing to do: the loop naps for a second or more
    const enqueued = performance.now();
    const started = await resultOf(await enqueue());
    assert.ok(started - enqueued < 600, `the job waited ${started - enqueued}ms for a poll`);
  }
});

test('polling: after work the fallback poll is back to a second — idle time before it does not count', async t => {
  const { worker, topic } = make(t, { handler: () => performance.now() });
  worker.start();
  await sleep(50); // an empty poll: the fallback has started to back off
  await run(worker);
  await sleep(50); // the poll after that job found nothing: napping again
  const inserted = performance.now();
  const { rows } = await db.query(`INSERT INTO ${TABLE} (topic) VALUES ($1) RETURNING id`, [topic]); // nobody wakes the worker
  const started = await resultOf(rows[0].id);
  assert.ok(started - inserted < 1500, `found after ${Math.round(started - inserted)}ms`);
});

test('wake: rows inserted behind the worker’s back run once it is woken', async t => {
  const { worker, topic } = make(t, { handler: () => 'ran' });
  worker.start();
  await sleep(50); // the first poll found nothing; the loop is napping
  const { rows } = await db.query(`INSERT INTO ${TABLE} (topic) VALUES ($1) RETURNING id`, [topic]);
  worker.wake();
  assert.equal(await resultOf(rows[0].id), 'ran');
});

test('wake: one that comes while a poll is on its way is not lost', async t => {
  // the same database, except that every poll is answered 100 ms late
  const slow = {
    query: async (text, params) => {
      const result = await db.query(text, params);
      if (SQL.claim.test(text)) await sleep(100);
      return result;
    },
  };
  const { worker } = make(t, { handler: () => performance.now() }, slow);
  worker.start();
  await sleep(50); // the first poll found nothing, and its answer is still on the way
  const added = performance.now();
  const started = await run(worker);
  assert.ok(started - added < 600, `the job waited ${Math.round(started - added)}ms`);
});

test('claim: a row another transaction holds is passed over, not waited for', async t => {
  const { worker } = make(t, { handler: () => 'ran' });
  const { ids } = await worker.addBatch([{}, {}, {}]);
  const other = await db.connect();
  try {
    await other.query('BEGIN');
    await other.query(`SELECT 1 FROM ${TABLE} WHERE id = $1 FOR UPDATE`, [ids[0]]);
    worker.start();
    assert.equal(await resultOf(ids[2]), 'ran'); // a claim waiting for that lock would have run nothing
    assert.equal((await fetchRow(ids[0])).status, 'P');
  } finally {
    await other.query('ROLLBACK');
    other.release();
  }
  worker.wake();
  assert.equal(await resultOf(ids[0]), 'ran');
});

test('a claimed job runs even if its row is deleted meanwhile — the outcome simply has nowhere to go', async t => {
  let ran = 0;
  const { worker, errors, topic } = make(t, {
    concurrency: 1,
    handler: async () => {
      if (++ran === 1) await db.query(`DELETE FROM ${TABLE} WHERE topic = $1`, [topic]); // "cancel" — too late for this batch
    },
  });
  await worker.addBatch([{}, {}, {}]);
  worker.start();
  await until(() => ran === 3);
  assert.deepEqual(errors, []);
});

test('a run that lost its row mid-flight does not overwrite what replaced it', async t => {
  // what a second worker on the topic, or a manual fix, would do while the handler is still busy
  const { worker, errors } = make(t, {
    handler: async job => {
      await db.query(`UPDATE ${TABLE} SET status = 'F', result = '"theirs"' WHERE id = $1`, [job.id]);
      if (job.data.fail) throw new Error('stale failure');
      return 'stale success';
    },
  });
  worker.start();
  for (const fail of [false, true]) {
    const settled = next(worker, fail ? 'failed' : 'completed');
    const id = await worker.addJob({ data: { fail } });
    await settled;
    const row = await fetchRow(id);
    assert.deepEqual([row.status, row.result, row.retry_count, row.completed_at], ['F', 'theirs', 0, null]);
  }
  assert.deepEqual(errors, []);
});

// ---------------------------------------------------------------- rate limits

test('topicRate: the topic as a whole is held to its window', async t => {
  const starts = [];
  const { worker } = make(t, { topicRate: { max: 2, windowMs: 400 }, handler: () => starts.push(performance.now()) });
  const { ids } = await worker.addBatch(Array.from({ length: 5 }, () => ({})));
  worker.start();
  await until(() => starts.length === 5);
  // Two per window: the 3rd waits for the 1st to leave, the 5th for the 3rd. The exact arithmetic is unit-tested on a
  // fake clock; the slack here is for timers.
  assert.ok(starts[2] - starts[0] >= 350, `3rd started ${starts[2] - starts[0]}ms after the 1st`);
  assert.ok(starts[4] - starts[2] >= 350, `5th started ${starts[4] - starts[2]}ms after the 3rd`);
  assert.ok(starts[1] - starts[0] < 300 && starts[3] - starts[2] < 300, 'jobs inside a window are not delayed');
});

test('topicRate: stopping and starting the worker does not reset the window', async t => {
  const { worker } = make(t, { topicRate: { max: 1, windowMs: 400 }, handler: () => performance.now() });
  worker.start();
  const first = await run(worker);
  await worker.stop();
  worker.start();
  const second = await run(worker);
  assert.ok(second - first >= 350, `the second job started ${Math.round(second - first)}ms after the first`);
});

test('scopeRate: each scope is held to its window, jobs without a scope are not', async t => {
  const starts = {};
  const { worker } = make(t, { scopeRate: { max: 1, windowMs: 400 }, handler: job => (starts[job.data.name] = performance.now()) });
  const { ids } = await worker.addBatch([
    { scope: 'A', data: { name: 'a1' } },
    { scope: 'A', data: { name: 'a2' } },
    { scope: 'B', data: { name: 'b1' } },
    { data: { name: 'free1' } },
    { data: { name: 'free2' } },
  ]);
  worker.start();
  await Promise.all(ids.map(id => resultOf(id)));
  assert.ok(starts.a2 - starts.a1 >= 350, `a2 started ${starts.a2 - starts.a1}ms after a1`);
  for (const name of ['b1', 'free1', 'free2']) assert.ok(starts[name] - starts.a1 < 300, `${name} was held back`);
});

test('scopeRate: one busy scope cannot fill a batch — other scopes get their turn', async t => {
  const order = [];
  const { worker } = make(t, { concurrency: 1, scopeRate: { max: 1, windowMs: 100 }, handler: job => order.push(job.data.name) });
  await worker.addBatch([
    { scope: 'BUSY', data: { name: 'busy1' } },
    { scope: 'BUSY', data: { name: 'busy2' } },
    { scope: 'BUSY', data: { name: 'busy3' } },
    { scope: 'QUIET', data: { name: 'quiet' } },
    { data: { name: 'free' } },
  ]);
  worker.start();
  await until(() => order.length === 5);
  // each poll takes one job per scope, in queue order
  assert.deepEqual(order, ['busy1', 'quiet', 'free', 'busy2', 'busy3']);
});

test('scopeRate: a max of two takes two jobs of a scope per poll', async t => {
  const order = [];
  const { worker } = make(t, { concurrency: 1, scopeRate: { max: 2, windowMs: 100 }, handler: job => order.push(job.data.name) });
  await worker.addBatch([
    { scope: 'BUSY', data: { name: 'busy1' } },
    { scope: 'BUSY', data: { name: 'busy2' } },
    { scope: 'BUSY', data: { name: 'busy3' } },
    { scope: 'BUSY', data: { name: 'busy4' } },
    { scope: 'QUIET', data: { name: 'quiet' } },
  ]);
  worker.start();
  await until(() => order.length === 5);
  assert.deepEqual(order, ['busy1', 'busy2', 'quiet', 'busy3', 'busy4']);
});

test('scopeRate: the cap looks at the worker\'s own topic only', async t => {
  const { worker: other } = make(t); // never started: its jobs stay pending
  await other.addBatch([{ scope: 'SHARED', priority: 9 }, { scope: 'SHARED', priority: 9 }]);
  const { worker } = make(t, { scopeRate: { max: 1, windowMs: 50 }, handler: () => 'mine' });
  worker.start();
  // were the cap counted across topics, the other topic's two older, more urgent jobs would fill this scope's one place
  assert.equal(await run(worker, { scope: 'SHARED' }), 'mine');
});

test('scopeRate: a max beyond what a batch — or an SQL integer — can hold is fine', async t => {
  const { worker } = make(t, { scopeRate: { max: 2 ** 31, windowMs: 1000 }, handler: () => 'ran' });
  worker.start();
  assert.equal(await run(worker, { scope: 'A' }), 'ran');
});

test('scopeRate: the cap follows priority inside a scope and ignores jobs that are not due', async t => {
  const order = [];
  const { worker } = make(t, { concurrency: 1, scopeRate: { max: 1, windowMs: 50 }, handler: job => order.push(job.data.name) });
  await worker.addBatch([
    { scope: 'A', data: { name: 'later' }, startAfter: new Date(Date.now() + 3_600_000), priority: 9 },
    { scope: 'A', data: { name: 'normal' } },
    { scope: 'A', data: { name: 'urgent' }, priority: 5 },
  ]);
  worker.start();
  await until(() => order.length === 2);
  assert.deepEqual(order, ['urgent', 'normal']);
});

test('stop: claimed jobs whose turn never came go back to pending, untouched', async t => {
  let ran = 0;
  const { worker } = make(t, { concurrency: 1, topicRate: { max: 1, windowMs: 60_000 }, handler: () => ++ran });
  const { ids } = await worker.addBatch([{}, {}, {}]);
  worker.start();
  await resultOf(ids[0]);
  await sleep(30); // the second job is waiting out the window, the third has not been reached
  for (const id of ids.slice(1)) assert.equal((await fetchRow(id)).status, 'R');
  await worker.stop();
  assert.equal(ran, 1);
  for (const id of ids.slice(1)) {
    const row = await fetchRow(id);
    assert.deepEqual([row.status, row.started_at, row.retry_count], ['P', null, 0]);
  }
});

test('stop: handlers in flight finish, and the rest of the batch goes back to pending, untouched', async t => {
  const gate = Promise.withResolvers();
  let runs = 0;
  const { worker, topic } = make(t, {
    concurrency: 2,
    handler: () => {
      runs++;
      return gate.promise;
    },
  });
  await worker.addBatch(Array.from({ length: 6 }, () => ({})));
  worker.start();
  await until(() => runs === 2, 'two handlers running');
  const stopping = worker.stop();
  gate.resolve('done');
  await stopping;
  const { rows } = await db.query(`SELECT status, retry_count, started_at FROM ${TABLE} WHERE topic = $1 ORDER BY id`, [topic]);
  assert.deepEqual(rows.map(r => r.status), ['C', 'C', 'P', 'P', 'P', 'P']);
  assert.ok(rows.slice(2).every(r => r.retry_count === 0 && r.started_at === null));
  assert.equal(runs, 2);
});

test('stop: a release the database refuses is reported, and made good when the worker starts again', async t => {
  const { query, state } = flaky(SQL.release);
  let ran = 0;
  const { worker, errors, topic } = make(t, { concurrency: 1, topicRate: { max: 1, windowMs: 60_000 }, handler: () => ++ran }, { query });
  const { ids } = await worker.addBatch([{}, {}]);
  worker.start();
  await resultOf(ids[0]);
  await sleep(30);
  await worker.stop();
  assert.deepEqual(messages(errors), [`pg-throttle: loop error (topic=${topic}) <- db down`]);
  assert.equal((await fetchRow(ids[1])).status, 'R');
  worker.start(); // it still knows that job never started
  await sleep(50);
  await worker.stop();
  const row = await fetchRow(ids[1]);
  assert.deepEqual([row.status, row.retry_count, ran, state.hits], ['P', 0, 1, 1]); // released — not taken for an interrupted run
});

// ---------------------------------------------------------------- failures and retries

test('retry: a failing job is retried with its count raised, then succeeds', async t => {
  const { worker } = make(t, {
    handler: job => {
      if (job.retryCount < 2) throw new Error(`attempt ${job.retryCount}`);
      return `ok after ${job.retryCount} retries`;
    },
  });
  const events = record(worker);
  worker.start();
  const id = await worker.addJob({});
  assert.equal(await resultOf(id), 'ok after 2 retries');
  assert.deepEqual(
    events.map(([name, jobId, err, delayMs]) => [name, jobId, err?.message, delayMs]).filter(([name]) => name === 'retrying'),
    [
      ['retrying', id, 'attempt 0', 0],
      ['retrying', id, 'attempt 1', 0],
    ],
  );
  assert.deepEqual([(await fetchRow(id)).status, (await fetchRow(id)).retry_count], ['C', 2]);
});

test('retry: the delay doubles per retry and is capped at five minutes', async t => {
  const { worker } = make(t, { retryDelayMs: 1000, retryLimit: 50, handler: () => Promise.reject(new Error('nope')) });
  const delays = [];
  worker.on('retrying', (job, err, delayMs) => delays.push(delayMs));
  worker.start();
  const id = await worker.addJob({});
  const attempt = async (retryCount, expected) => {
    await db.query(`UPDATE ${TABLE} SET start_after = NULL, retry_count = $2 WHERE id = $1`, [id, retryCount]);
    worker.wake();
    await until(() => delays.length === expected);
  };
  await until(() => delays.length === 1);
  const row = await fetchRow(id);
  assert.deepEqual([row.status, row.retry_count, row.started_at], ['P', 1, null]);
  assert.ok(row.start_after - Date.now() > 0 && row.start_after - Date.now() <= 1000);
  await attempt(1, 2);
  await attempt(3, 3);
  await attempt(20, 4);
  assert.deepEqual(delays, [1000, 2000, 8000, 300_000]);
});

test('retry: a huge retry count with a zero delay still yields a valid delay', async t => {
  const { worker } = make(t, { retryDelayMs: 0, retryLimit: 32_767, handler: job => (job.retryCount === 2000 ? Promise.reject(new Error('nope')) : 'ok') });
  const id = await worker.addJob({});
  await db.query(`UPDATE ${TABLE} SET retry_count = 2000 WHERE id = $1`, [id]);
  const retrying = next(worker, 'retrying');
  worker.start();
  assert.equal((await retrying)[2], 0); // 0 * 2**2000 would be NaN
  assert.equal(await resultOf(id), 'ok');
});

test('retry: once the retries are spent the job fails, with the error summary stored', async t => {
  let runs = 0;
  const { worker } = make(t, {
    retryLimit: 2,
    handler: () => {
      runs++;
      throw new TypeError('always broken');
    },
  });
  const events = record(worker);
  const failed = next(worker, 'failed');
  worker.start();
  const id = await worker.addJob({});
  const [, err] = await failed;
  assert.deepEqual([err.name, err.message], ['TypeError', 'always broken']);
  assert.equal(runs, 3);
  const row = await fetchRow(id);
  assert.deepEqual([row.status, row.retry_count, row.result], ['F', 2, { name: 'TypeError', message: 'always broken' }]);
  assert.ok(row.completed_at instanceof Date);
  assert.deepEqual(events.map(e => e[0]), ['started', 'active', 'retrying', 'active', 'retrying', 'active', 'failed']);
});

test('retry: retryLimit 0 fails on the first error, and err.retryAfterMs does not buy another attempt', async t => {
  let runs = 0;
  const { worker } = make(t, { retryLimit: 0, handler: job => Promise.reject(Object.assign(new Error(`run ${++runs}`), job.data)) });
  worker.start();
  await assert.rejects(run(worker), /run 1/);
  await assert.rejects(run(worker, { data: { retryAfterMs: 1 } }), /run 2/);
  assert.equal(runs, 2);
});

test('err.retry = false fails the job at once, whatever else the error asks for', async t => {
  let runs = 0;
  const { worker } = make(t, {
    handler: () => {
      runs++;
      throw Object.assign(new Error('bad input'), { retry: false, retryAfterMs: 1 });
    },
  });
  worker.start();
  const id = await worker.addJob({});
  await assert.rejects(resultOf(id), /bad input/);
  assert.equal(runs, 1);
  assert.deepEqual([(await fetchRow(id)).status, (await fetchRow(id)).retry_count], ['F', 0]);
});

test('err.retryAfterMs schedules the retry itself — within sane bounds', async t => {
  const { worker } = make(t, { retryDelayMs: 1000, handler: job => Promise.reject(Object.assign(new Error('429'), { retryAfterMs: job.data.retryAfterMs })) });
  const delays = {};
  worker.on('retrying', (job, err, delayMs) => (delays[job.data.name] = delayMs));
  worker.start();
  const { ids } = await worker.addBatch([
    { data: { name: 'header', retryAfterMs: 7500.5 } },
    { data: { name: 'negative', retryAfterMs: -1e300 } },
    { data: { name: 'huge', retryAfterMs: 1e300 } },
    { data: { name: 'nan', retryAfterMs: NaN } },
    { data: { name: 'text', retryAfterMs: '5' } },
  ]);
  await until(() => Object.keys(delays).length === 5);
  assert.deepEqual(delays, { header: 7500.5, negative: 0, huge: 365 * 86_400_000, nan: 1000, text: 1000 });
  const year = (await fetchRow(ids[2])).start_after - Date.now();
  assert.ok(year > 364 * 86_400_000 && year <= 365 * 86_400_000, 'the clamped delay reached the table');
});

test('anything can be thrown: the summary copes', async t => {
  const { worker } = make(t, {
    retryLimit: 0,
    handler: job => {
      throw job.data.thrown === 'undefined' ? undefined : job.data.thrown;
    },
  });
  worker.start();
  const stored = async thrown => {
    const id = await worker.addJob({ data: { thrown } });
    return (await finished(id)).result;
  };
  assert.deepEqual(await stored('a string'), { name: 'Error', message: 'a string' });
  assert.deepEqual(await stored(null), { name: 'Error', message: 'null' });
  assert.deepEqual(await stored('undefined'), { name: 'Error', message: 'undefined' });
  assert.deepEqual(await stored({ name: 'Custom', message: 42 }), { name: 'Custom', message: '42' });
});

test('a thrown value that cannot even be printed still fails its job, not the loop', async t => {
  const { worker, errors } = make(t, {
    retryLimit: 0,
    handler: () => {
      throw Object.create(null);
    },
  });
  worker.start();
  const id = await worker.addJob({});
  assert.deepEqual((await finished(id)).result, { name: 'Error', message: 'pg-throttle: the handler threw a value that cannot be printed' });
  assert.deepEqual(errors, []);
});

test('stored errors: capped in size, with URL credentials masked', async t => {
  const { worker } = make(t, {
    retryLimit: 0,
    handler: job => {
      throw Object.assign(new Error(job.data.message), { name: job.data.name ?? 'Error' });
    },
  });
  worker.start();
  const stored = async data => {
    const failed = next(worker, 'failed');
    const id = await worker.addJob({ data });
    const [, live] = await failed;
    return { live, result: (await fetchRow(id)).result };
  };

  const secret = await stored({ message: 'connect postgres://admin:s3cret@db.internal:5432/app failed; also https://tok:p@ss@api.x/y' });
  assert.equal(secret.result.message, 'connect postgres://***@db.internal:5432/app failed; also https://***@api.x/y');
  assert.match(secret.live.message, /s3cret/); // listeners still get the original error

  const harmless = 'mail a@b.com about http://x.com/p?to=a@b.com or http://host:8080/ and a://b';
  assert.equal((await stored({ message: harmless })).result.message, harmless);

  const long = await stored({ message: 'x'.repeat(990) + ' https://user:hunter2@host/' + 'y'.repeat(5000), name: 'N'.repeat(500) });
  assert.equal(long.result.message.length, 1000);
  assert.ok(!long.result.message.includes('hunter'), 'a credential survived the cut');
  assert.equal(long.result.name, 'N'.repeat(100));
});

test('handlerTimeoutMs: a hung handler frees its slot and the job takes the failure path', async t => {
  const { worker, errors } = make(t, {
    handlerTimeoutMs: 50,
    retryLimit: 1,
    handler: async job => {
      if (job.retryCount === 0) {
        await sleep(150);
        throw new Error('the abandoned run failing later must not surface');
      }
      return 'second run';
    },
  });
  const retrying = next(worker, 'retrying');
  worker.start();
  const id = await worker.addJob({});
  assert.equal((await retrying)[1].message, 'pg-throttle: handler timed out after 50ms');
  assert.equal(await resultOf(id), 'second run');
  await sleep(150); // let the abandoned run reject
  assert.deepEqual(errors, []);
});

test('handlerTimeoutMs: 0 disables the timeout', async t => {
  const { worker } = make(t, { handlerTimeoutMs: 0, handler: () => sleep(100).then(() => 'slow but fine') });
  worker.start();
  assert.equal(await run(worker), 'slow but fine');
});

// ---------------------------------------------------------------- stored results

test('results Postgres cannot hold are degraded in storage, never lost', async t => {
  const circular = { name: 'loop' };
  circular.self = circular;
  const results = {
    nul: { text: 'a\u0000b', 'key\u0000': 1 },
    surrogate: { text: '😀'.slice(0, 1) + '!', ok: '😀' },
    literal: 'a backslash-u \\u0000 and \\ud83d stay as typed',
    bigint: { id: 123n, list: [1n] },
    circular,
    hostile: { toJSON() { throw new Error('no'); } }, // prettier-ignore
    fn: () => 1,
  };
  const { worker, errors } = make(t, { handler: job => results[job.data.kind] });
  worker.start();
  const stored = async kind => {
    const completed = next(worker, 'completed');
    const id = await worker.addJob({ data: { kind } });
    const [, live] = await completed;
    assert.equal(live, results[kind]); // listeners get the original value
    const row = await fetchRow(id);
    assert.equal(row.status, 'C');
    return row.result;
  };
  assert.deepEqual(await stored('nul'), { text: 'a\ufffdb', 'key\ufffd': 1 });
  assert.deepEqual(await stored('surrogate'), { text: '\ufffd!', ok: '😀' });
  assert.equal(await stored('literal'), results.literal);
  assert.deepEqual(await stored('bigint'), { id: '123', list: ['1'] });
  assert.equal(await stored('circular'), '[Unserializable]'); // no partial copy: it could carry whatever the object held
  assert.equal(await stored('hostile'), '[Unserializable]');
  assert.equal(await stored('fn'), null);
  assert.deepEqual(errors, []);
});

// ---------------------------------------------------------------- interrupted jobs

test("interrupted: a job left 'R' by a dead process is retried as a failed attempt", async t => {
  const { worker, topic } = make(t, { retryDelayMs: 1000, handler: job => `ran with retryCount ${job.retryCount}` });
  const { rows } = await db.query(`INSERT INTO ${TABLE} (topic, status, started_at) VALUES ($1, 'R', now()) RETURNING id`, [topic]);
  const id = rows[0].id;
  const retrying = next(worker, 'retrying');
  worker.start();
  const [job, err, delayMs] = await retrying;
  assert.deepEqual([job.id, err.message, delayMs], [id, 'pg-throttle: interrupted before the job finished', 1000]);
  const row = await fetchRow(id);
  assert.deepEqual([row.status, row.retry_count, row.started_at], ['P', 1, null]);
  assert.ok(row.start_after > new Date(), 'it backs off like any other retry');

  await db.query(`UPDATE ${TABLE} SET start_after = NULL WHERE id = $1`, [id]);
  worker.wake();
  assert.equal(await resultOf(id), 'ran with retryCount 1');
});

test('interrupted: a job that keeps killing its worker runs out of retries and fails', async t => {
  let ran = 0;
  const { worker, topic } = make(t, { retryLimit: 3, handler: () => ++ran });
  const { rows } = await db.query(`INSERT INTO ${TABLE} (topic, status, started_at, retry_count) VALUES ($1, 'R', now(), 3) RETURNING id`, [topic]);
  const failed = next(worker, 'failed');
  worker.start();
  assert.equal((await failed)[0].id, rows[0].id);
  const row = await fetchRow(rows[0].id);
  assert.deepEqual([row.status, row.retry_count, row.result], ['F', 3, { name: 'Error', message: 'pg-throttle: interrupted before the job finished' }]);
  assert.equal(ran, 0);
});

test('interrupted: looked for at start and after a database error — not on every poll', async t => {
  let checks = 0;
  const counting = { query: (text, params) => (SQL.running.test(text) && checks++, db.query(text, params)) };
  const { worker } = make(t, { handler: () => 'ok' }, counting);
  worker.start();
  for (let i = 0; i < 3; i++) await run(worker); // three polls
  assert.equal(checks, 1);
});

test('interrupted: looked for again each time the worker is started', async t => {
  const { worker, topic } = make(t);
  worker.start();
  await sleep(50); // the check of the first start is over
  await worker.stop();
  // meanwhile another process ran this topic, and died
  const { rows } = await db.query(`INSERT INTO ${TABLE} (topic, status, started_at) VALUES ($1, 'R', now()) RETURNING id`, [topic]);
  const retrying = next(worker, 'retrying');
  worker.start();
  const [job, err] = await retrying;
  assert.equal(job.id, rows[0].id);
  assert.equal(err.message, 'pg-throttle: interrupted before the job finished');
});

test('interrupted: only the worker’s own topic is touched', async t => {
  const { worker, topic } = make(t);
  const { rows } = await db.query(
    `INSERT INTO ${TABLE} (topic, status, started_at) VALUES ('SOMEONE.ELSE', 'R', now()), ($1, 'R', now()) RETURNING id`,
    [topic],
  );
  const retrying = next(worker, 'retrying');
  worker.start();
  const [job] = await retrying;
  await worker.stop(); // the check has run to its end
  assert.equal(job.id, rows[1].id);
  assert.equal((await fetchRow(rows[0].id)).status, 'R');
});

test('an outcome whose write fails once is written again — the handler does not run twice', async t => {
  let calls = 0;
  const hiccups = {
    async query(text, params) {
      if (!SQL.finish.test(text)) return db.query(text, params);
      calls++;
      if (calls === 1) throw new Error('never sent'); // the first job's write fails outright
      const result = await db.query(text, params);
      if (calls === 3) throw new Error('answer lost'); // the second job's write lands, but its answer does not
      return result;
    },
  };
  let runs = 0;
  const { worker, errors } = make(t, { retryLimit: 0, handler: job => (job.data.fail ? Promise.reject(new Error(`failed ${++runs}`)) : `done ${++runs}`) }, hiccups);
  const events = record(worker);
  worker.start();
  assert.equal(await run(worker), 'done 1');
  await assert.rejects(run(worker, { data: { fail: true } }), { message: 'failed 2' });
  await until(() => events.length === 5);
  assert.deepEqual([runs, calls], [2, 4]);
  assert.deepEqual(events.map(e => e[0]), ['started', 'active', 'completed', 'active', 'failed']);
  assert.deepEqual(errors, []);
});

test('interrupted: a result the table could not record is settled the same way, without a restart', async t => {
  const { query, state } = flaky(SQL.finish, 2); // the write and its second attempt
  let runs = 0;
  const { worker, errors, topic } = make(t, { handler: () => `run ${++runs}` }, { query });
  const events = record(worker);
  worker.start();
  const id = await worker.addJob({});
  await until(() => errors.length === 1);
  worker.wake(); // out of the backoff
  assert.equal(await resultOf(id), 'run 2');
  await until(() => events.length === 5);
  assert.equal(state.hits, 2);
  assert.deepEqual(messages(errors), [`pg-throttle: loop error (topic=${topic}) <- db down`]);
  assert.deepEqual(events.map(e => e[0]), ['started', 'active', 'retrying', 'active', 'completed']);
  assert.equal(events[2][2].message, 'pg-throttle: interrupted before the job finished');
  assert.deepEqual([(await fetchRow(id)).status, (await fetchRow(id)).retry_count], ['C', 1]);
});

test('interrupted: a failure the table could not record is settled the same way', async t => {
  const { query } = flaky(SQL.retry);
  let runs = 0;
  const { worker, errors } = make(t, { handler: () => (++runs === 1 ? Promise.reject(new Error('first run failed')) : 'recovered') }, { query });
  worker.start();
  const id = await worker.addJob({});
  await until(() => errors.length === 1);
  worker.wake();
  assert.equal(await resultOf(id), 'recovered');
  assert.equal(errors.length, 1);
  assert.match(errors[0].message, /loop error/);
  assert.equal((await fetchRow(id)).retry_count, 1);
});

test('interrupted: a failure whose record could not be written is settled as interrupted, once', async t => {
  const { query } = flaky(SQL.finish, 2);
  const { worker, errors } = make(t, { retryLimit: 0, handler: () => Promise.reject(new Error('handler failed')) }, { query });
  const failed = [];
  worker.on('failed', (job, err) => failed.push(err.message));
  worker.start();
  const id = await worker.addJob({});
  await until(() => errors.length === 1);
  worker.wake();
  assert.equal((await finished(id)).result.message, 'pg-throttle: interrupted before the job finished');
  await until(() => failed.length === 1);
  assert.deepEqual(failed, ['pg-throttle: interrupted before the job finished']);
});

test('interrupted: a batch claimed in the table but never received is not stranded — its jobs spend an attempt', async t => {
  let lost = false;
  const lossy = {
    async query(text, params) {
      const result = await db.query(text, params);
      if (SQL.claim.test(text) && result.rows.length && !lost) {
        lost = true;
        throw new Error('connection reset');
      }
      return result;
    },
  };
  const { worker, errors } = make(t, { handler: job => `ran with retryCount ${job.retryCount}` }, lossy);
  worker.start();
  const id = await worker.addJob({});
  await until(() => errors.length === 1); // the row is now 'R' in the table, and the worker never heard of it
  worker.wake();
  assert.equal(await resultOf(id), 'ran with retryCount 1');
});

// ---------------------------------------------------------------- database trouble

test('the loop survives a failing poll and reports it', async t => {
  const { query } = flaky(SQL.claim);
  const { worker, errors, topic } = make(t, { handler: () => 'ran' }, { query });
  worker.start();
  await until(() => errors.length === 1);
  assert.deepEqual(messages(errors), [`pg-throttle: loop error (topic=${topic}) <- db down`]);
  assert.equal(await run(worker), 'ran'); // enqueueing wakes it out of the backoff
});

test('the loop survives a database that is down at startup', async t => {
  const { query } = flaky(SQL.running);
  const { worker, errors, topic } = make(t, { handler: () => 'ran' }, { query });
  const { rows } = await db.query(`INSERT INTO ${TABLE} (topic, status, started_at) VALUES ($1, 'R', now()) RETURNING id`, [topic]);
  worker.start();
  await until(() => errors.length === 1);
  assert.match(errors[0].message, /loop error/);
  worker.wake();
  assert.equal(await resultOf(rows[0].id), 'ran'); // the interrupted job was still found on the next pass
});

// Eight jobs, three slots; the first job's outcome cannot be written (the write and its second attempt both fail).
function brokenBatch(t, alsoFails = /never/) {
  const state = { ids: [], finishes: 2, releases: 1, runs: {} };
  const database = {
    query(text, params) {
      const failing = (SQL.finish.test(text) && params[0] === state.ids[0] && state.finishes-- > 0) || (alsoFails.test(text) && state.releases-- > 0);
      return failing ? Promise.reject(new Error('db down')) : db.query(text, params);
    },
  };
  const made = make(t, { concurrency: 3, handler: job => sleep(20).then(() => (state.runs[job.id] = (state.runs[job.id] ?? 0) + 1)) }, database);
  return { ...made, state };
}

test('a database error mid-batch ends the batch — jobs whose turn never came go back to pending, untouched', async t => {
  const { worker, errors, state } = brokenBatch(t);
  state.ids = (await worker.addBatch(Array.from({ length: 8 }, () => ({})))).ids;
  worker.start();
  await until(() => errors.length === 1);
  // the two other slots finished the jobs they held, then stopped instead of working on through the batch
  assert.equal(Object.keys(state.runs).length, 3);
  assert.equal((await db.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE id = ANY($1) AND status = 'R'`, [state.ids])).rows[0].n, 6);
  worker.wake();
  await Promise.all(state.ids.map(id => resultOf(id)));
  const rows = (await db.query(`SELECT retry_count FROM ${TABLE} WHERE id = ANY($1) ORDER BY id`, [state.ids])).rows;
  assert.deepEqual(rows.map(r => r.retry_count), [1, 0, 0, 0, 0, 0, 0, 0]); // only the job that ran unrecorded spent an attempt
  assert.deepEqual(state.ids.map(id => state.runs[id]), [2, 1, 1, 1, 1, 1, 1, 1]);
});

test('a release that fails after such an error is tried again before the interrupted jobs are looked for', async t => {
  const { worker, errors, state } = brokenBatch(t, SQL.release);
  state.ids = (await worker.addBatch(Array.from({ length: 8 }, () => ({})))).ids;
  worker.start();
  await until(() => errors.length === 1);
  worker.wake(); // this pass fails on the release
  await until(() => errors.length === 2);
  worker.wake();
  await Promise.all(state.ids.map(id => resultOf(id)));
  const rows = (await db.query(`SELECT retry_count FROM ${TABLE} WHERE id = ANY($1) ORDER BY id`, [state.ids])).rows;
  assert.deepEqual(rows.map(r => r.retry_count), [1, 0, 0, 0, 0, 0, 0, 0]); // the five unstarted ones were not taken for interrupted
  assert.equal(errors.length, 2);
});

test('an onError that throws cannot stop the worker', async t => {
  const { query } = flaky(SQL.claim);
  const { worker } = make(
    t,
    {
      handler: () => 'still working',
      onError: () => {
        throw new Error('the logger is down');
      },
    },
    { query },
  );
  worker.on('active', () => {
    throw new Error('listener bug'); // reported through the same broken onError
  });
  const stopped = [];
  worker.on('stopped', () => stopped.push(true));
  worker.start();
  await sleep(50); // the failed poll has been reported by now
  assert.equal(await run(worker), 'still working');
  assert.deepEqual(stopped, []);
});

test('an async onError that rejects cannot end the process', async t => {
  const { query } = flaky(SQL.claim);
  const onError = async () => {
    throw new Error('the logger is down');
  };
  const { worker } = make(t, { handler: () => 'still working', onError }, { query });
  worker.start();
  await sleep(50); // the failed poll has been reported by now
  assert.equal(await run(worker), 'still working');
});

test('enqueueing surfaces database errors to the caller', async t => {
  const { query } = flaky(SQL.insert, 2);
  const { worker } = make(t, {}, { query });
  worker.start();
  await assert.rejects(worker.addJob({}), /db down/);
  await assert.rejects(worker.addBatch([{}]), /db down/);
});

// ---------------------------------------------------------------- listeners

test('a throwing listener is reported and breaks nothing', async t => {
  const { worker, errors } = make(t, { handler: () => 'ok' });
  worker.on('active', () => {
    throw new Error('listener bug');
  });
  worker.start();
  assert.equal(await run(worker), 'ok');
  assert.deepEqual(messages(errors), ["pg-throttle: 'active' listener threw <- listener bug"]);
});

test('an async listener that rejects is reported instead of crashing the process', async t => {
  const { worker, errors } = make(t, { handler: () => 'ok' });
  worker.on('completed', async () => {
    throw new Error('async listener bug');
  });
  worker.start();
  assert.equal(await run(worker), 'ok');
  await until(() => errors.length === 1);
  assert.deepEqual(messages(errors), ['pg-throttle: async listener rejected <- async listener bug']);
});

test('on / once / off', async t => {
  const { worker } = make(t, { handler: () => 'ok' });
  const calls = { on: 0, once: 0, off: 0 };
  const removed = () => calls.off++;
  worker.on('completed', () => calls.on++);
  worker.once('completed', () => calls.once++);
  worker.on('completed', removed);
  worker.off('completed', removed);
  worker.start();
  await run(worker);
  await run(worker);
  await until(() => calls.on === 2);
  assert.deepEqual(calls, { on: 2, once: 1, off: 0 });
});

test('errors go to console.error unless onError is given', async t => {
  const logged = t.mock.method(console, 'error', () => {});
  const { worker } = make(t, { onError: undefined, handler: () => 'ok' });
  worker.on('completed', () => {
    throw new Error('listener bug');
  });
  worker.start();
  await run(worker);
  await until(() => logged.mock.callCount() === 1);
  assert.equal(logged.mock.calls[0].arguments[0].message, "pg-throttle: 'completed' listener threw");
});

// ---------------------------------------------------------------- lifecycle

test('start and stop: idempotent, restartable, and announced', async t => {
  const { worker } = make(t, { handler: () => 'ok' });
  const events = record(worker);
  await worker.stop(); // never started
  worker.start();
  worker.start(); // already running
  assert.equal(await run(worker), 'ok');
  await worker.stop();
  await worker.stop();
  worker.start();
  assert.equal(await run(worker), 'ok');
  await worker.stop();
  assert.deepEqual(events.map(e => e[0]), ['started', 'active', 'completed', 'stopped', 'started', 'active', 'completed', 'stopped']);
});

test('stop: waits for the handlers in flight, and start() refuses to race it', async t => {
  const gate = Promise.withResolvers();
  const { worker } = make(t, { handler: () => gate.promise });
  worker.start();
  const id = await worker.addJob({});
  await next(worker, 'active');
  let stopped = false;
  const stopping = worker.stop().then(() => (stopped = true));
  await sleep(50);
  assert.equal(stopped, false);
  assert.throws(() => worker.start(), { message: 'pg-throttle: await stop() before start()' });
  gate.resolve('finished');
  await stopping;
  assert.deepEqual([(await fetchRow(id)).status, (await fetchRow(id)).result], ['C', 'finished']);
});
