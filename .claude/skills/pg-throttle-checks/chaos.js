// Chaos run: random database faults (before the query, and after it, so the answer is lost), random handler
// outcomes, stop/start cycles. Then it checks what the library promises. About 15 seconds.
//   DATABASE_URL=postgres://… node .claude/skills/pg-throttle-checks/chaos.js
const { Pool } = require('pg');
const { createWorker, setup } = require('../../..');

const sleep = ms => new Promise(r => setTimeout(r, ms));
const db = new Pool({ connectionString: process.env.DATABASE_URL, max: 30 });
const RETRY_LIMIT = 3;
const SCOPE = { max: 3, windowMs: 40 };
const TOPIC = { max: 60, windowMs: 100 };

let chaos = true;
const faults = { before: 0, after: 0 };
const faulty = {
  async query(text, params) {
    if (chaos) {
      const r = Math.random();
      if (r < 0.01) { faults.before++; throw new Error('fault: never sent'); }
      if (r < 0.02) { faults.after++; await db.query(text, params); throw new Error('fault: answer lost'); }
    }
    return db.query(text, params);
  },
};

const crashes = [];
process.on('unhandledRejection', err => crashes.push(`unhandledRejection: ${err?.message}`));
process.on('uncaughtException', err => crashes.push(`uncaughtException: ${err?.message}`));

(async () => {
  await db.query('DROP SCHEMA IF EXISTS soak CASCADE; CREATE SCHEMA soak');
  await setup(db, { schema: 'soak' });

  const runs = new Map(); // id → handler invocations
  const starts = []; // [time, scope]
  let onErrors = 0;
  const worker = createWorker(faulty, {
    schema: 'soak', topic: 'SOAK', retryLimit: RETRY_LIMIT, retryDelayMs: 1, handlerTimeoutMs: 40,
    concurrency: 20, batchSize: 100, topicRate: TOPIC, scopeRate: SCOPE,
    onError: () => onErrors++,
    handler: async job => {
      starts.push([performance.now(), job.scope]);
      runs.set(job.id, (runs.get(job.id) ?? 0) + 1);
      const r = Math.random();
      if (r < 0.10) throw new Error('boom');
      if (r < 0.13) throw Object.assign(new Error('fatal'), { retry: false });
      if (r < 0.16) throw Object.assign(new Error('429'), { retryAfterMs: 5 });
      if (r < 0.19) { await sleep(80); return 'too slow'; }
      if (r < 0.22) return { text: 'a\u0000b', n: 1n };
      await sleep(Math.random() * 5);
      return { ok: job.data.n };
    },
  });
  worker.start();

  // enqueue through the faulty client, retrying what it drops
  const insist = async fn => { for (;;) try { return await fn(); } catch (err) { if (!/^fault/.test(err.message)) throw err; } };
  let n = 0;
  for (let b = 0; b < 6; b++) {
    await insist(() => worker.addBatch(Array.from({ length: 250 }, () => ({ data: { n: n++ }, scope: Math.random() < 0.2 ? null : `S${Math.floor(Math.random() * 30)}`, priority: Math.floor(Math.random() * 3) }))));
  }
  // note: an insert whose answer was lost is retried above, so there can be more rows than n — every row must still settle

  const added = { ok: 0, refused: 0, fault: 0 };
  const waits = [];
  const cycling = (async () => {
    const until = Date.now() + 12_000;
    while (Date.now() < until) {
      await sleep(100 + Math.random() * 300);
      for (let i = 0; i < 5; i++) {
        waits.push(worker.addJob({ data: { n: n++ }, scope: `R${i}` }).then(
          () => added.ok++,
          err => (/^fault/.test(err.message) ? added.fault++ : added.refused++),
        ));
      }
      if (Math.random() < 0.5) { await worker.stop(); worker.start(); }
    }
  })();
  await cycling;
  await Promise.all(waits);

  chaos = false; // calm: let everything drain on a healthy database, with the same worker — no restart
  worker.start();
  const deadline = Date.now() + 120_000;
  let open;
  do {
    worker.wake();
    await sleep(200);
    open = (await db.query(`SELECT count(*)::int AS n FROM soak.throttle_jobs WHERE status IN ('P','R')`)).rows[0].n;
  } while (open > 0 && Date.now() < deadline);
  await worker.stop();

  // ---- invariants
  const problems = [...crashes];
  const { rows } = await db.query(`SELECT id, status, retry_count, scope, result FROM soak.throttle_jobs`);
  const by = { C: 0, F: 0, P: 0, R: 0 };
  let neverRan = 0;
  for (const row of rows) {
    by[row.status]++;
    const ran = runs.get(row.id) ?? 0;
    if (row.status !== 'C' && row.status !== 'F') problems.push(`job ${row.id} is still ${row.status}`);
    if (row.retry_count > RETRY_LIMIT) problems.push(`job ${row.id} retry_count ${row.retry_count}`);
    if (ran > row.retry_count + 1) problems.push(`job ${row.id} ran ${ran} times with retry_count ${row.retry_count}`);
    if (row.status === 'C' && ran === 0) problems.push(`job ${row.id} completed without running`);
    if (ran === 0) neverRan++;
  }
  // rate limits, measured where they are promised: at handler start (1ms of slack for the timestamps themselves)
  const within = (times, windowMs, max, what) => {
    times.sort((a, b) => a - b);
    for (let i = max; i < times.length; i++) if (times[i] - times[i - max] < windowMs - 1) return problems.push(`${what}: ${max + 1} starts within ${(times[i] - times[i - max]).toFixed(2)}ms (limit ${max} per ${windowMs}ms)`);
  };
  within(starts.map(s => s[0]), TOPIC.windowMs, TOPIC.max, 'topic');
  const perScope = new Map();
  for (const [t, scope] of starts) if (scope != null) perScope.set(scope, [...(perScope.get(scope) ?? []), t]);
  for (const [scope, times] of perScope) within(times, SCOPE.windowMs, SCOPE.max, `scope ${scope}`);

  console.log({ rows: rows.length, by, handlerRuns: starts.length, neverRanButFailed: neverRan, faults, onErrors, added });
  console.log(problems.length ? `PROBLEMS (${problems.length}):\n` + problems.slice(0, 25).join('\n') : 'all invariants hold');
  await db.query('DROP SCHEMA soak CASCADE');
  await db.end();
  process.exit(problems.length ? 1 : 0);
})();
