// Everything that needs no database.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const { createWorker, setup } = require('..');
const createLimiter = require('../src/limiter');
const { createClock, withTimeout } = require('../src/clock');

const MAX_TIMER_MS = 2 ** 31 - 1;
const settled = async promise => Promise.race([promise.then(() => true), new Promise(resolve => setImmediate(resolve, false))]);

// ---------------------------------------------------------------- the package

test('the public surface: two functions, by require and by import, and a worker of eight methods', async () => {
  const api = require('pg-throttle'); // by name, so through "exports" in package.json
  const esm = await import('pg-throttle');
  assert.deepEqual(Object.keys(api), ['createWorker', 'setup']);
  assert.equal(esm.createWorker, api.createWorker); // named imports work from ESM
  assert.equal(esm.setup, api.setup);
  const worker = api.createWorker({ query() {} }, { handler() {} });
  assert.deepEqual(Object.keys(worker), ['start', 'stop', 'wake', 'addJob', 'addBatch', 'on', 'off', 'once']);
});

test('setup: sends exactly the SQL that the README shows under "Table"', async () => {
  let sent;
  const db = {
    query: async text => {
      sent = text;
    },
  };
  await setup(db);
  const readme = fs.readFileSync(path.join(__dirname, '../README.md'), 'utf8');
  const shown = readme.slice(readme.indexOf('## Table')).match(/```sql\n([\s\S]*?)```/)[1];
  const squeeze = sql => sql.replace(/\s+/g, ' ').trim();
  assert.equal(squeeze(sent), squeeze(shown));
});

test('polling: an idle worker naps 1 s, 2 s, 4 s … up to a minute, and starts over when it is started again', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let polls = 0;
  const db = {
    query: async text => {
      if (text.startsWith('WITH picked')) polls += 1;
      return { rows: [] };
    },
  };
  const worker = createWorker(db, { handler() {} });
  const settle = () => new Promise(resolve => setImmediate(resolve));

  async function idle(naps) {
    let expected = polls + 1; // the first poll comes at once
    worker.start();
    await settle();
    assert.equal(polls, expected, 'no poll at start');
    for (const ms of naps) {
      t.mock.timers.tick(ms - 1);
      await settle();
      assert.equal(polls, expected, `polled before ${ms} ms were over`);
      t.mock.timers.tick(1);
      await settle();
      expected += 1;
      assert.equal(polls, expected, `no poll after ${ms} ms`);
    }
    await worker.stop();
  }

  await idle([1000, 2000, 4000, 8000, 16_000, 32_000, 60_000, 60_000]);
  await idle([1000, 2000]);
});

// ---------------------------------------------------------------- limiter

function limiterAt(rates) {
  const time = { now: 0 };
  return { time, limiter: createLimiter(rates, () => time.now) };
}

test('limiter: without rates every job is admitted and no scope depth applies', () => {
  const { limiter } = limiterAt({});
  assert.equal(limiter.scopeDepth, null);
  for (let i = 0; i < 100; i++) assert.equal(limiter.reserve({ topic: 'T', scope: 'A' }), 0);
});

test('limiter: a topic window admits max jobs, then reports the wait until the oldest leaves', () => {
  const { limiter, time } = limiterAt({ topicRate: { max: 2, windowMs: 1000 } });
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  time.now = 400;
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  time.now = 500;
  assert.equal(limiter.reserve({ topic: 'T' }), 500); // the t=0 entry leaves at t=1000
  time.now = 999;
  assert.equal(limiter.reserve({ topic: 'T' }), 1);
  time.now = 1000;
  assert.equal(limiter.reserve({ topic: 'T' }), 0); // sliding, not fixed: only the t=0 slot is free
  assert.equal(limiter.reserve({ topic: 'T' }), 400); // the t=400 entry leaves at t=1400
});

test('limiter: a refused job records nothing', () => {
  const { limiter, time } = limiterAt({ topicRate: { max: 1, windowMs: 100 } });
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  for (let i = 0; i < 5; i++) assert.equal(limiter.reserve({ topic: 'T' }), 100);
  time.now = 100;
  assert.equal(limiter.reserve({ topic: 'T' }), 0); // the refusals did not extend the window
});

test('limiter: scope windows count each scope on its own and skip jobs without a scope', () => {
  const { limiter } = limiterAt({ scopeRate: { max: 1, windowMs: 1000 } });
  assert.equal(limiter.scopeDepth, 1);
  assert.equal(limiter.reserve({ topic: 'T', scope: 'A' }), 0);
  assert.equal(limiter.reserve({ topic: 'T', scope: 'B' }), 0);
  assert.equal(limiter.reserve({ topic: 'T', scope: 'A' }), 1000);
  for (let i = 0; i < 5; i++) assert.equal(limiter.reserve({ topic: 'T', scope: null }), 0);
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
});

test('limiter: every window must have room, and the longest wait wins', () => {
  const { limiter, time } = limiterAt({
    topicRate: [
      { max: 2, windowMs: 100 },
      { max: 3, windowMs: 1000 },
    ],
  });
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  assert.equal(limiter.reserve({ topic: 'T' }), 100); // short window full
  time.now = 100;
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  time.now = 200;
  assert.equal(limiter.reserve({ topic: 'T' }), 800); // short window free, long one full until t=1000
});

test('limiter: all-or-nothing across dimensions — a job the scope refuses does not spend the topic', () => {
  const { limiter } = limiterAt({ topicRate: { max: 2, windowMs: 1000 }, scopeRate: { max: 1, windowMs: 1000 } });
  assert.equal(limiter.reserve({ topic: 'T', scope: 'A' }), 0);
  assert.equal(limiter.reserve({ topic: 'T', scope: 'A' }), 1000); // scope A full; must not take the topic's second slot
  assert.equal(limiter.reserve({ topic: 'T', scope: 'B' }), 0);
  assert.equal(limiter.reserve({ topic: 'T', scope: 'C' }), 1000); // now the topic is full
});

test('limiter: whatever else a rate object carries changes nothing', () => {
  const { limiter } = limiterAt({ topicRate: { max: 1, windowMs: 1000, dim: 'scope', records: null } });
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  assert.equal(limiter.reserve({ topic: 'T' }), 1000);
});

test('limiter: scopeDepth is the tightest scope window', () => {
  const { limiter } = limiterAt({
    scopeRate: [
      { max: 5, windowMs: 1000 },
      { max: 2, windowMs: 100 },
    ],
  });
  assert.equal(limiter.scopeDepth, 2);
});

test('limiter: stays exact across the periodic sweep of idle scopes', () => {
  const { limiter, time } = limiterAt({ scopeRate: { max: 1, windowMs: 1000 } });
  for (let i = 0; i < 9_998; i++) assert.equal(limiter.reserve({ topic: 'T', scope: `S${i}` }), 0);
  time.now = 500;
  assert.equal(limiter.reserve({ topic: 'T', scope: 'LIVE' }), 0);
  time.now = 1200; // every S* entry has expired, LIVE has not
  assert.equal(limiter.reserve({ topic: 'T', scope: 'LIVE' }), 300); // the 10,000th reserve sweeps — and must keep LIVE
  assert.equal(limiter.reserve({ topic: 'T', scope: 'S1' }), 0);
  time.now = 1500;
  assert.equal(limiter.reserve({ topic: 'T', scope: 'LIVE' }), 0);
});

test('limiter: a window that held many thousands of starts empties in one go', () => {
  const { limiter, time } = limiterAt({ topicRate: { max: 50_000, windowMs: 1000 } });
  for (let i = 0; i < 50_000; i++) assert.equal(limiter.reserve({ topic: 'T' }), 0);
  assert.equal(limiter.reserve({ topic: 'T' }), 1000);
  time.now = 1000;
  for (let i = 0; i < 50_000; i++) assert.equal(limiter.reserve({ topic: 'T' }), 0); // all of them are free again
  assert.equal(limiter.reserve({ topic: 'T' }), 1000);
});

test('limiter: uses a real clock by default', () => {
  const limiter = createLimiter({ topicRate: { max: 1, windowMs: 60_000 } });
  assert.equal(limiter.reserve({ topic: 'T' }), 0);
  const wait = limiter.reserve({ topic: 'T' });
  assert.ok(wait > 59_000 && wait <= 60_000, `wait was ${wait}`);
});

// ---------------------------------------------------------------- clock

test('clock: a nap ends when its time is up', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const clock = createClock();
  const nap = clock.nap(1000);
  t.mock.timers.tick(999);
  assert.equal(await settled(nap), false);
  t.mock.timers.tick(1);
  assert.equal(await settled(nap), true);
});

test('clock: wake ends a nap early, and a wake between naps is kept for the next one', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const clock = createClock();
  const nap = clock.nap(60_000);
  clock.wake();
  assert.equal(await settled(nap), true);

  clock.wake(); // nobody is napping
  assert.equal(await settled(clock.nap(60_000)), true); // consumed here…
  assert.equal(await settled(clock.nap(60_000)), false); // …exactly once
});

test('clock: wake never ends a rate wait', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const clock = createClock();
  const wait = clock.wait(1000);
  clock.wake();
  assert.equal(await settled(wait), false);
  t.mock.timers.tick(1000);
  assert.equal(await settled(wait), true);
});

test('clock: stop ends every sleep, and nothing sleeps while stopped', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const clock = createClock();
  const sleeps = [clock.nap(60_000), clock.wait(60_000), clock.wait(60_000)];
  assert.equal(clock.stopped, false);
  clock.stop();
  assert.equal(clock.stopped, true);
  for (const sleep of sleeps) assert.equal(await settled(sleep), true);
  assert.equal(await settled(clock.wait(60_000)), true);
  assert.equal(await settled(clock.nap(60_000)), true);
});

test('clock: reset clears the stop and any pending wake', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const clock = createClock();
  clock.wake();
  clock.stop();
  clock.reset();
  assert.equal(clock.stopped, false);
  assert.equal(await settled(clock.nap(60_000)), false);
});

test('clock: a sleep longer than a timer can hold is cut to the maximum, not to 1ms', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const clock = createClock();
  const wait = clock.wait(MAX_TIMER_MS * 4);
  t.mock.timers.tick(1000);
  assert.equal(await settled(wait), false);
  t.mock.timers.tick(MAX_TIMER_MS - 1000);
  assert.equal(await settled(wait), true);
});

// ---------------------------------------------------------------- withTimeout

test('withTimeout: without a timeout the promise passes through untouched', () => {
  const promise = Promise.resolve(1);
  assert.equal(withTimeout(promise, 0, 'unused'), promise);
});

test('withTimeout: settles with the promise when it is first, and leaves no timer behind', async t => {
  const cleared = t.mock.method(globalThis, 'clearTimeout'); // a leftover timer would keep the process alive for the whole timeout
  assert.equal(await withTimeout(Promise.resolve('ok'), 60_000, 'unused'), 'ok');
  assert.equal(cleared.mock.callCount(), 1);
  await assert.rejects(withTimeout(Promise.reject(new Error('boom')), 60_000, 'unused'), /boom/);
  assert.equal(cleared.mock.callCount(), 2);
});

test('withTimeout: rejects once the time is up, while the work itself goes on', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const work = Promise.withResolvers();
  const hasty = withTimeout(work.promise, 100, 'too slow');
  const patient = withTimeout(work.promise, 10_000, 'unused');
  t.mock.timers.tick(100);
  await assert.rejects(hasty, { message: 'too slow' });
  work.resolve('late');
  assert.equal(await patient, 'late'); // the work was not cancelled
});

test('withTimeout: a timeout longer than a timer can hold is cut to the maximum, not to 1ms', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const never = new Promise(() => {});
  const waiting = withTimeout(never, MAX_TIMER_MS * 4, 'timed out');
  t.mock.timers.tick(1000);
  assert.equal(await settled(waiting.catch(() => {})), false);
  t.mock.timers.tick(MAX_TIMER_MS - 1000);
  await assert.rejects(waiting, /timed out/);
});
